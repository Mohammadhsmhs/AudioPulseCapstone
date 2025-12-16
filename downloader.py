
import logging.config
import os
import bda_boilerplate as funcs
import time
import threading
import concurrent.futures
import logging
import json
from datetime import datetime

# Global configuration
LOG_FILE = os.path.join("logs", "download_log.txt")
MAX_WORKERS = 5
RETRY_ATTEMPTS = 2

# Thread-safe semaphore for logging
semaphore = threading.Semaphore(1)


def ensure_logs_directory():
    """Create the logs directory if it doesn't exist."""
    os.makedirs("logs", exist_ok=True)


def log_download(url: str, success: bool, error_msg: str = ""):
    """
    Thread-safe logging function that records download attempts.
    
    Args:
        url: The URL that was attempted
        success: Whether the download succeeded
        error_msg: Error message if download failed
    """
    log_entry = {
        "timestamp": datetime.now().isoformat(timespec='seconds'),
        "url": url.strip(),
        "download": success,
    }
    if not success and error_msg:
        log_entry["error"] = error_msg
    
    semaphore.acquire()
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(log_entry, ensure_ascii=False) + "\n")
    finally:
        semaphore.release()


def load_urls(file_path: str = "video_urls.txt") -> list:
    """
    Load URLs from a text file.
    
    Args:
        file_path: Path to the file containing URLs
        
    Returns:
        List of URLs to download
        
    Raises:
        FileNotFoundError: If the URL file doesn't exist
    """
    try:
        with open(file_path, "r", encoding="latin-1") as file:
            lines = [line.strip() for line in file if line.strip()]
        return lines
    except FileNotFoundError:
        raise FileNotFoundError(f"URL file not found: {file_path}")


def download_single_url(url: str) -> bool:
    """
    Download a single URL with retry logic.
    
    Args:
        url: The URL to download
        
    Returns:
        True if download succeeded, False otherwise
    """
    for attempt in range(RETRY_ATTEMPTS):
        try:
            funcs.download_youtube_audio_with_metadata(url)
            log_download(url, True)
            return True
        except Exception as e:
            if attempt == RETRY_ATTEMPTS - 1:
                print(f"❌ Failed to download after {RETRY_ATTEMPTS} attempts: {url}")
                print(f"   Error: {e}")
                log_download(url, False, str(e))
                return False
            else:
                print(f"⚠️  Error downloading {url}, retrying... (attempt {attempt + 1}/{RETRY_ATTEMPTS})")
                print(f"   Error: {e}")
                time.sleep(1)  # Brief pause before retry
    return False


def download_serial(urls: list) -> float:
    """
    Download URLs sequentially (one at a time).
    
    Args:
        urls: List of URLs to download
        
    Returns:
        Total time taken for all downloads
    """
    start = time.perf_counter()
    successful_downloads = 0
    
    for url in urls:
        if download_single_url(url):
            successful_downloads += 1
    
    end = time.perf_counter()
    duration = end - start
    
    print(f"Serial download completed:")
    print(f"  - Total time: {duration:.2f} seconds")
    print(f"  - Successful: {successful_downloads}/{len(urls)}")
    print(f"  - Failed: {len(urls) - successful_downloads}/{len(urls)}")
    
    return duration


def download_parallel(urls: list) -> float:
    """
    Download URLs in parallel using thread pool.
    
    Args:
        urls: List of URLs to download
        
    Returns:
        Total time taken for all downloads
    """
    start = time.perf_counter()
    successful_downloads = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submit all download tasks
        future_to_url = {executor.submit(download_single_url, url): url for url in urls}
        
        # Process completed downloads
        for future in concurrent.futures.as_completed(future_to_url):
            if future.result():
                successful_downloads += 1
    
    end = time.perf_counter()
    duration = end - start
    
    print(f"Parallel download completed:")
    print(f"  - Total time: {duration:.2f} seconds")
    print(f"  - Successful: {successful_downloads}/{len(urls)}")
    print(f"  - Failed: {len(urls) - successful_downloads}/{len(urls)}")
    print(f"  - Max workers: {MAX_WORKERS}")
    
    return duration


def run_download():
    """
    Run the complete download pipeline (serial + parallel).
    
    Returns:
        Dictionary containing timing results and statistics
    """
    print("=== AudioPulse Download Pipeline ===\n")
    
    # Initialize logging
    ensure_logs_directory()
    
    # Load URLs
    print("Loading URLs from video_urls.txt...")
    try:
        urls = load_urls()
        print(f"Loaded {len(urls)} URLs\n")
    except FileNotFoundError as e:
        print(f"Error: {e}")
        return {}
    
    # Run serial download
    print("=== Serial Download Mode ===")
    serial_time = download_serial(urls)
    print()
    
    # Run parallel download
    print("=== Parallel Download Mode ===")
    parallel_time = download_parallel(urls)
    print()
    
    # Performance comparison
    speedup = serial_time / parallel_time if parallel_time > 0 else 0
    print("=== Performance Comparison ===")
    print(f"Serial time:   {serial_time:.2f} seconds")
    print(f"Parallel time: {parallel_time:.2f} seconds")
    print(f"Speedup:       {speedup:.2f}x")
    print(f"Time saved:    {serial_time - parallel_time:.2f} seconds")
    
    return {
        "serial_time": serial_time,
        "parallel_time": parallel_time,
        "speedup": speedup,
        "urls_processed": len(urls)
    }


if __name__ == "__main__":
    run_download()