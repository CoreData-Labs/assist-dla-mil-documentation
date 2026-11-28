# Import asyncio to run asynchronous Playwright operations.
import asyncio

# Import logging to record detailed execution information.
import logging

# Import re to validate PDF filenames using regular expressions.
import re

# Import Path to manage directories and file paths.
from pathlib import Path

# Import async_playwright to automate the Chromium browser.
from playwright.async_api import async_playwright

# Define the DLA Quick Search website URL.
BASE_URL = "https://quicksearch.dla.mil/qsUpdates.aspx"

# Define the base URL containing the PDF documents.
PDF_BASE_URL = "https://quicksearch.dla.mil/Transient/AssistUpdates/"

# Define the directory where downloaded PDF documents will be stored.
OUTPUT_DIRECTORY = Path("PDFs")

# Define the CSS selector for the year dropdown.
YEAR_SELECTOR = "#DropDownListYear"

# Define the CSS selector for the PDF date dropdown.
DATE_SELECTOR = "#DropDownListDate"

# Define the maximum time to wait for HTTP requests in milliseconds.
REQUEST_TIMEOUT = 60000

# Define the pause between real downloads in seconds to be polite to the server.
DOWNLOAD_DELAY = 0.3

# Compile the expected YYYY-MM-DD.pdf filename pattern once for reuse.
FILENAME_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}\.pdf", re.IGNORECASE)

# Configure logging to display DEBUG and higher severity messages.
logging.basicConfig(
    # Set the minimum logging level to DEBUG.
    level=logging.DEBUG,
    # Define the timestamp, severity level, and log message format.
    format="%(asctime)s [%(levelname)s] %(message)s",
)

# Create a logger for this downloader.
logger = logging.getLogger(__name__)


# Define a function that reports whether a complete copy of a PDF is already saved.
def already_downloaded(filename):

    # Build the path where this PDF would be stored locally.
    output_file = OUTPUT_DIRECTORY / filename

    # Return True only if the file exists and is not empty.
    return output_file.exists() and output_file.stat().st_size > 0


# Define an asynchronous function to extract all available years.
async def get_available_years(page):

    # Log that year extraction has started.
    logger.info("Extracting available years.")

    # Locate every option inside the year dropdown and keep values that look like years.
    years = await page.locator(f"{YEAR_SELECTOR} option").evaluate_all("""
        options => options
            .map(option => option.value)
            .filter(value => /^\\d{4}$/.test(value))
        """)

    # Log the number of years discovered and their values.
    logger.info("Found %s years: %s", len(years), years)

    # Return the extracted years to the calling function.
    return years


# Define an asynchronous function to select a year and wait for its postback.
async def select_year(page, year):

    # Log the year currently being processed.
    logger.info("Selecting year: %s", year)

    # Read the year that the dropdown currently has selected.
    current_year = await page.locator(YEAR_SELECTOR).input_value()

    # Check whether the requested year is already selected (no postback would fire).
    if current_year == year:

        # Log that the postback is being skipped because nothing will change.
        logger.info("Year %s is already selected; no postback needed.", year)

        # Wait until the PDF date dropdown is visible.
        await page.locator(DATE_SELECTOR).wait_for(state="visible")

        # Return early because the page already shows this year's data.
        return

    # Start waiting for the ASP.NET POST response before selecting the year.
    async with page.expect_response(
        # Accept only POST requests targeting the DLA updates page.
        lambda response: (
            response.request.method == "POST" and "qsUpdates.aspx" in response.url
        ),
        # Raise a timeout error if the POST response takes too long.
        timeout=REQUEST_TIMEOUT,
    ) as response_info:

        # Select the requested year and trigger the dropdown change event.
        await page.locator(YEAR_SELECTOR).select_option(year)

    # Retrieve the completed HTTP response from the ASP.NET postback.
    response = await response_info.value

    # Check whether the server returned a successful HTTP status.
    if not response.ok:

        # Raise an exception if the year selection request failed.
        raise RuntimeError(f"Year {year} returned HTTP {response.status}")

    # Wait for the re-rendered page to finish loading after the postback.
    await page.wait_for_load_state("domcontentloaded")

    # Wait until the PDF date dropdown is visible after the postback.
    await page.locator(DATE_SELECTOR).wait_for(state="visible")

    # Log that the requested year has loaded successfully.
    logger.info("Year %s loaded successfully.", year)


# Define an asynchronous function to extract PDF filenames for the selected year.
async def extract_pdf_filenames(page):

    # Locate every option in the PDF date dropdown and keep values that look like PDF names.
    filenames = await page.locator(f"{DATE_SELECTOR} option").evaluate_all("""
        options => options
            .map(option => option.value)
            .filter(value =>
                /^\\d{4}-\\d{2}-\\d{2}\\.pdf$/i.test(value)
            )
        """)

    # Log the number of PDF filenames discovered.
    logger.info("Found %s PDF files.", len(filenames))

    # Return all discovered PDF filenames.
    return filenames


# Define an asynchronous function to download an individual PDF.
async def download_pdf(request_context, filename):

    # Validate the filename against the expected YYYY-MM-DD.pdf format.
    if not FILENAME_PATTERN.fullmatch(filename):

        # Log a warning when the filename does not match the expected format.
        logger.warning("Invalid PDF filename: %s", filename)

        # Return False to indicate that the download was unsuccessful.
        return False

    # Create the output directory if it does not already exist.
    OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)

    # Construct the final destination path using the original PDF filename.
    output_file = OUTPUT_DIRECTORY / filename

    # Construct a temporary path so a half-written file is never mistaken for a finished one.
    temporary_file = OUTPUT_DIRECTORY / (filename + ".part")

    # Construct the complete PDF download URL.
    pdf_url = PDF_BASE_URL + filename

    # Start exception handling for the HTTP download operation.
    try:

        # Log the complete URL of the PDF being downloaded.
        logger.info("Downloading: %s", pdf_url)

        # Send an HTTP GET request using the browser context request client.
        response = await request_context.get(pdf_url, timeout=REQUEST_TIMEOUT)

        # Check whether the server returned a successful HTTP response.
        if not response.ok:

            # Log the HTTP status code and filename when the request fails.
            logger.error("HTTP %s: %s", response.status, filename)

            # Return False because the PDF could not be downloaded.
            return False

        # Read the complete response body into memory.
        pdf_content = await response.body()

        # Verify that the response starts with the PDF file signature.
        if not pdf_content.startswith(b"%PDF-"):

            # Log an error if the server returned something other than a PDF.
            logger.error("Invalid PDF response: %s", filename)

            # Return False to avoid saving invalid response content.
            return False

        # Write the downloaded PDF bytes to the temporary file first.
        temporary_file.write_bytes(pdf_content)

        # Atomically rename the temporary file to its final name once fully written.
        temporary_file.replace(output_file)

        # Log the filename and downloaded file size in kilobytes.
        logger.info("Downloaded: %s (%.2f KB)", filename, len(pdf_content) / 1024)

        # Return True to indicate that the download succeeded.
        return True

    # Catch unexpected errors during the PDF download operation.
    except Exception:

        # Log the complete exception traceback for debugging.
        logger.exception("Failed to download: %s", filename)

        # Remove any leftover temporary file so it cannot pile up.
        temporary_file.unlink(missing_ok=True)

        # Return False because the download operation failed.
        return False


# Define the main asynchronous function that coordinates the downloader.
async def main():

    # Initialize the list of years so the summary works even if discovery fails.
    years = []

    # Initialize the number of successfully downloaded PDFs.
    total_downloaded = 0

    # Initialize the number of PDFs skipped because they already exist.
    total_skipped = 0

    # Initialize the number of failed PDF downloads.
    total_failed = 0

    # Create a set to prevent processing duplicate PDF filenames within this run.
    processed_files = set()

    # Create the PDF output directory if it does not already exist.
    OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)

    # Start the asynchronous Playwright runtime.
    async with async_playwright() as playwright:

        # Launch a Chromium browser without displaying its graphical interface.
        browser = await playwright.chromium.launch(headless=True)

        # Create a browser context to maintain cookies and session information.
        context = await browser.new_context()

        # Open a new browser page for the DLA website.
        page = await context.new_page()

        # Start a cleanup block to ensure the browser is closed.
        try:

            # Log that the DLA website is being opened.
            logger.info("Opening DLA Quick Search.")

            # Navigate to the DLA Quick Search updates page.
            await page.goto(
                BASE_URL, wait_until="domcontentloaded", timeout=REQUEST_TIMEOUT
            )

            # Wait until the year dropdown becomes visible.
            await page.locator(YEAR_SELECTOR).wait_for(state="visible")

            # Extract all available years from the website.
            years = await get_available_years(page)

            # Iterate through every available year.
            for year in years:

                # Start individual error handling for the current year.
                try:

                    # Select the year and wait for the ASP.NET postback.
                    await select_year(page, year)

                    # Extract all PDF filenames available for this year.
                    filenames = await extract_pdf_filenames(page)

                    # Iterate through every discovered PDF filename.
                    for filename in filenames:

                        # Skip filenames that have already been processed in this run.
                        if filename in processed_files:

                            # Continue with the next PDF filename.
                            continue

                        # Register the filename to prevent duplicate processing.
                        processed_files.add(filename)

                        # Check whether this PDF is already saved from an earlier run.
                        if already_downloaded(filename):

                            # Log that the file is being skipped.
                            logger.info("Skipping (already exists): %s", filename)

                            # Count the file as skipped.
                            total_skipped += 1

                            # Move on to the next PDF without downloading or waiting.
                            continue

                        # Download the PDF using the browser context session.
                        success = await download_pdf(context.request, filename)

                        # Increment the successful download counter.
                        if success:

                            # Add one to the successful download total.
                            total_downloaded += 1

                        # Handle the case where the download failed.
                        else:

                            # Add one to the failed download total.
                            total_failed += 1

                        # Wait briefly before requesting another PDF.
                        await asyncio.sleep(DOWNLOAD_DELAY)

                # Catch errors associated with processing the current year.
                except Exception:

                    # Log the exception without stopping the remaining years.
                    logger.exception("Failed processing year: %s", year)

        # Execute cleanup regardless of whether processing succeeds or fails.
        finally:

            # Close Chromium and release browser resources.
            await browser.close()

    # Log a visual separator before displaying the download summary.
    logger.info("=" * 60)

    # Log the download summary heading.
    logger.info("DOWNLOAD SUMMARY")

    # Log the total number of years discovered.
    logger.info("Years processed: %s", len(years))

    # Log the total number of unique PDF filenames discovered.
    logger.info("Unique PDFs found: %s", len(processed_files))

    # Log the total number of successful downloads.
    logger.info("Successfully downloaded: %s", total_downloaded)

    # Log the total number of PDFs skipped because they already existed.
    logger.info("Skipped (already existed): %s", total_skipped)

    # Log the total number of failed downloads.
    logger.info("Failed downloads: %s", total_failed)

    # Log the absolute path of the PDF output directory.
    logger.info("Output directory: %s", OUTPUT_DIRECTORY.resolve())

    # Log the final separator.
    logger.info("=" * 60)


# Execute the main function when this Python file is run directly.
if __name__ == "__main__":

    # Start the asynchronous downloader.
    asyncio.run(main())
