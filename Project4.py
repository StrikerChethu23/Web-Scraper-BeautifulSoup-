
import os
import sys
import time
import json
import csv
import re
import hashlib
import logging
import datetime
import threading
import queue
import random
from pathlib import Path
from typing import Dict, List, Optional, Any, Union
from dataclasses import dataclass, asdict
from urllib.parse import urljoin, urlparse
import requests
from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry
import pandas as pd
from bs4 import BeautifulSoup
import sqlite3

# Optional imports
try:
    from selenium import webdriver
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    from selenium.webdriver.chrome.options import Options
    from selenium.common.exceptions import TimeoutException, WebDriverException

    SELENIUM_AVAILABLE = True
except ImportError:
    SELENIUM_AVAILABLE = False

try:
    from fake_useragent import UserAgent

    FAKE_UA_AVAILABLE = True
except ImportError:
    FAKE_UA_AVAILABLE = False

try:
    from lxml import html

    LXML_AVAILABLE = True
except ImportError:
    LXML_AVAILABLE = False

try:
    import openpyxl

    EXCEL_AVAILABLE = True
except ImportError:
    EXCEL_AVAILABLE = False

class Config:
    """Configuration settings for Web Scraper"""

    # Request settings
    REQUEST_TIMEOUT = 30  # seconds
    REQUEST_DELAY = 1  # seconds between requests
    MAX_RETRIES = 3
    RETRY_BACKOFF = 2  # seconds

    # Scraping settings
    MAX_PAGES = 10
    USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

    # Headers
    HEADERS = {
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Accept-Encoding': 'gzip, deflate',
        'Connection': 'keep-alive',
    }

    # Export settings
    EXPORT_DIR = "data/export"
    EXPORT_FORMATS = ['csv', 'json', 'excel']
    CSV_DELIMITER = ','
    JSON_INDENT = 2

    # Database settings
    DB_FILE = "data/scraper.db"

    # Logging
    LOG_FILE = "logs/scraper.log"
    LOG_LEVEL = logging.INFO

    # Proxy settings
    USE_PROXY = False
    PROXY_LIST = []

    # Rate limiting
    RATE_LIMIT = 10  # requests per second
    RATE_LIMIT_PER_DOMAIN = 5

@dataclass
class ScrapedItem:
    """Represents a single scraped item"""
    url: str
    title: str
    description: str
    price: Optional[float]
    image_url: str
    category: str
    author: str
    date: str
    rating: float
    reviews: int
    availability: str
    tags: List[str]
    raw_data: Dict[str, Any]
    scraped_at: str

    def to_dict(self) -> Dict:
        """Convert to dictionary"""
        return asdict(self)


@dataclass
class ScraperConfig:
    """Configuration for a specific scraper"""
    name: str
    base_url: str
    start_urls: List[str]
    item_selector: str
    fields: Dict[str, Dict]
    pagination: Dict
    auth: Dict
    headers: Dict
    cookies: Dict
    proxy: str
    delay: float

class ScraperError(Exception):
    """Base scraper exception"""
    pass


class NetworkError(ScraperError):
    """Network-related errors"""
    pass


class ParsingError(ScraperError):
    """Parsing-related errors"""
    pass


class ValidationError(ScraperError):
    """Data validation errors"""
    pass

class RequestHandler:
    """
    Handles HTTP requests with retry logic, proxy support,
    and user-agent rotation
    """

    def __init__(self, config: Config):
        """
        Initialize request handler

        Args:
            config: Configuration object
        """
        self.config = config
        self.session = None
        self.user_agent = None

        if FAKE_UA_AVAILABLE:
            self.user_agent = UserAgent()

        self._setup_session()
        self.request_timestamps = []

    def _setup_session(self):
        """Setup requests session with retry logic"""
        self.session = requests.Session()

        # Setup retry strategy
        retry_strategy = Retry(
            total=self.config.MAX_RETRIES,
            backoff_factor=self.config.RETRY_BACKOFF,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS"]
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

        # Set default headers
        self.session.headers.update(self.config.HEADERS)

    def get_user_agent(self) -> str:
        """
        Get a user agent string

        Returns:
            User agent string
        """
        if self.user_agent:
            try:
                return self.user_agent.random
            except Exception:
                pass

        return self.config.USER_AGENT

    def get(self, url: str, params: Dict = None,
            headers: Dict = None, timeout: int = None) -> requests.Response:
        """
        Perform a GET request

        Args:
            url: URL to request
            params: Query parameters
            headers: Custom headers
            timeout: Request timeout

        Returns:
            Response object
        """
        return self._request('GET', url, params=params,
                             headers=headers, timeout=timeout)

    def post(self, url: str, data: Dict = None,
             headers: Dict = None, timeout: int = None) -> requests.Response:
        """
        Perform a POST request

        Args:
            url: URL to request
            data: POST data
            headers: Custom headers
            timeout: Request timeout

        Returns:
            Response object
        """
        return self._request('POST', url, data=data,
                             headers=headers, timeout=timeout)

    def _request(self, method: str, url: str, **kwargs) -> requests.Response:
        """
        Make a request with rate limiting and error handling

        Args:
            method: HTTP method
            url: URL
            **kwargs: Additional request parameters

        Returns:
            Response object

        Raises:
            NetworkError: If request fails
        """
        # Rate limiting
        self._apply_rate_limit()

        # Set user agent
        headers = kwargs.pop('headers', {})
        headers['User-Agent'] = self.get_user_agent()
        kwargs['headers'] = headers

        # Set timeout
        if 'timeout' not in kwargs:
            kwargs['timeout'] = self.config.REQUEST_TIMEOUT

        try:
            response = self.session.request(method, url, **kwargs)
            response.raise_for_status()
            return response

        except requests.RequestException as e:
            raise NetworkError(f"Request failed for {url}: {e}")

    def _apply_rate_limit(self):
        """Apply rate limiting"""
        current_time = time.time()
        window = 1.0  # 1 second window

        # Clean old timestamps
        self.request_timestamps = [
            ts for ts in self.request_timestamps
            if current_time - ts < window
        ]

        # Check rate limit
        if len(self.request_timestamps) >= self.config.RATE_LIMIT:
            sleep_time = window - (current_time - self.request_timestamps[0])
            if sleep_time > 0:
                time.sleep(sleep_time)

        self.request_timestamps.append(current_time)

    def download_file(self, url: str, file_path: str) -> bool:
        """
        Download a file

        Args:
            url: File URL
            file_path: Local file path

        Returns:
            True if downloaded successfully
        """
        try:
            response = self.get(url, stream=True)

            os.makedirs(os.path.dirname(file_path), exist_ok=True)

            with open(file_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)

            return True

        except Exception as e:
            logging.error(f"Download failed for {url}: {e}")
            return False

class WebScraperEngine:
    """
    Main web scraper engine that handles parsing and extraction
    """

    def __init__(self, config: Config = None):
        """
        Initialize web scraper engine

        Args:
            config: Configuration object
        """
        self.config = config or Config()
        self.request_handler = RequestHandler(self.config)
        self.scraped_items = []
        self.errors = []
        self.stats = {
            'pages_scraped': 0,
            'items_scraped': 0,
            'items_valid': 0,
            'errors': 0
        }

        # Setup logging
        self._setup_logging()

        print("✅ Web Scraper Engine initialized")

    def _setup_logging(self):
        """Setup logging configuration"""
        try:
            os.makedirs(os.path.dirname(self.config.LOG_FILE), exist_ok=True)

            logging.basicConfig(
                filename=self.config.LOG_FILE,
                level=self.config.LOG_LEVEL,
                format='%(asctime)s - %(levelname)s - %(message)s',
                datefmt='%Y-%m-%d %H:%M:%S'
            )

            # Also log to console
            console_handler = logging.StreamHandler()
            console_handler.setLevel(logging.INFO)
            formatter = logging.Formatter('%(levelname)s: %(message)s')
            console_handler.setFormatter(formatter)
            logging.getLogger('').addHandler(console_handler)

        except Exception as e:
            print(f"⚠️ Logging setup error: {e}")

    def scrape_url(self, url: str, scraper_config: ScraperConfig = None) -> List[ScrapedItem]:
        """
        Scrape a single URL

        Args:
            url: URL to scrape
            scraper_config: Scraper configuration

        Returns:
            List of ScrapedItem objects
        """
        try:
            print(f"🔍 Scraping: {url}")

            # Get page content
            response = self.request_handler.get(url)

            # Parse HTML
            soup = BeautifulSoup(response.content, 'html.parser')

            # Extract items based on configuration
            if scraper_config:
                items = self._extract_items_with_config(soup, scraper_config, url)
            else:
                # Use default extraction
                items = self._extract_items_generic(soup, url)

            # Process items
            processed_items = []
            for item in items:
                processed_item = self._process_item(item, url)
                if processed_item:
                    processed_items.append(processed_item)

            self.stats['pages_scraped'] += 1
            self.stats['items_scraped'] += len(processed_items)

            print(f"✅ Found {len(processed_items)} items")

            return processed_items

        except NetworkError as e:
            self.stats['errors'] += 1
            logging.error(f"Network error for {url}: {e}")
            return []
        except Exception as e:
            self.stats['errors'] += 1
            logging.error(f"Error scraping {url}: {e}")
            return []

    def _extract_items_generic(self, soup: BeautifulSoup, url: str) -> List[Dict]:
        """
        Generic item extraction (heuristic-based)

        Args:
            soup: BeautifulSoup object
            url: Page URL

        Returns:
            List of extracted items as dictionaries
        """
        items = []

        # Try to find product/item containers
        # Common containers: article, div with class 'item', 'product', etc.
        containers = soup.find_all(['article', 'div', 'li', 'tr'],
                                   class_=re.compile(r'(item|product|listing|entry|post)', re.I))

        if not containers:
            # If no containers found, treat the whole page as one item
            containers = [soup]

        for container in containers:
            item = {}

            # Extract title
            title = container.find(['h1', 'h2', 'h3', 'h4'],
                                   class_=re.compile(r'(title|name|heading)', re.I))
            if title:
                item['title'] = title.get_text(strip=True)

            # Extract description
            desc = container.find(['p', 'div', 'span'],
                                  class_=re.compile(r'(description|summary|content|body)', re.I))
            if desc:
                item['description'] = desc.get_text(strip=True)[:500]

            # Extract price
            price = container.find(attrs={'class': re.compile(r'(price|cost)', re.I)})
            if price:
                price_text = price.get_text(strip=True)
                # Try to extract numeric price
                price_match = re.search(r'[\d,]+\.?\d*', price_text)
                if price_match:
                    item['price'] = float(price_match.group().replace(',', ''))

            # Extract image
            img = container.find('img')
            if img:
                src = img.get('src') or img.get('data-src')
                if src:
                    item['image_url'] = urljoin(url, src)

            # Extract author
            author = container.find(class_=re.compile(r'(author|byline)', re.I))
            if author:
                item['author'] = author.get_text(strip=True)

            # Extract date
            date = container.find(class_=re.compile(r'(date|time|published)', re.I))
            if date:
                item['date'] = date.get_text(strip=True)

            # Extract rating
            rating = container.find(class_=re.compile(r'(rating|score|stars)', re.I))
            if rating:
                rating_text = rating.get_text(strip=True)
                # Try to extract numeric rating
                rating_match = re.search(r'[\d.]+', rating_text)
                if rating_match:
                    item['rating'] = float(rating_match.group())

            # Extract URL
            link = container.find('a')
            if link:
                href = link.get('href')
                if href:
                    item['url'] = urljoin(url, href)
            else:
                item['url'] = url

            # Extract tags
            tags = container.find_all(class_=re.compile(r'(tag|label|category)', re.I))
            if tags:
                item['tags'] = [tag.get_text(strip=True) for tag in tags]

            if item:
                items.append(item)

        return items

    def _extract_items_with_config(self, soup: BeautifulSoup,
                                   config: ScraperConfig, url: str) -> List[Dict]:
        """
        Extract items using custom configuration

        Args:
            soup: BeautifulSoup object
            config: Scraper configuration
            url: Page URL

        Returns:
            List of extracted items as dictionaries
        """
        items = []

        # Find item containers
        containers = soup.select(config.item_selector)

        for container in containers:
            item = {'url': url}

            for field_name, field_config in config.fields.items():
                selector = field_config.get('selector')
                field_type = field_config.get('type', 'text')
                attribute = field_config.get('attribute')
                required = field_config.get('required', False)
                default = field_config.get('default')

                # Extract element
                elements = container.select(selector)

                if elements:
                    element = elements[0]

                    if field_type == 'text':
                        value = element.get_text(strip=True)
                    elif field_type == 'attribute':
                        value = element.get(attribute) if attribute else None
                    elif field_type == 'html':
                        value = str(element)
                    elif field_type == 'link':
                        href = element.get('href')
                        value = urljoin(url, href) if href else None
                    elif field_type == 'image':
                        src = element.get('src') or element.get('data-src')
                        value = urljoin(url, src) if src else None
                    elif field_type == 'list':
                        value = [el.get_text(strip=True) for el in elements]
                    else:
                        value = element.get_text(strip=True)

                    # Process value based on type
                    if field_type == 'float':
                        try:
                            value = float(re.sub(r'[^\d.]', '', value))
                        except ValueError:
                            value = None
                    elif field_type == 'int':
                        try:
                            value = int(re.sub(r'[^\d]', '', value))
                        except ValueError:
                            value = None
                    elif field_type == 'date':
                        # Try to parse date
                        pass

                    if value:
                        item[field_name] = value
                    elif required:
                        # Skip this item if required field is missing
                        item = None
                        break
                    else:
                        item[field_name] = default
                else:
                    if required:
                        item = None
                        break
                    else:
                        item[field_name] = default

            if item:
                items.append(item)

        return items

    def _process_item(self, item: Dict, url: str) -> Optional[ScrapedItem]:
        """
        Process and validate scraped item

        Args:
            item: Raw item dictionary
            url: Source URL

        Returns:
            ScrapedItem object or None if invalid
        """
        try:
            # Extract fields with defaults
            scraped_item = ScrapedItem(
                url=item.get('url', url),
                title=item.get('title', 'Unknown Title'),
                description=item.get('description', '')[:500],
                price=item.get('price'),
                image_url=item.get('image_url', ''),
                category=item.get('category', 'General'),
                author=item.get('author', 'Unknown'),
                date=item.get('date', datetime.datetime.now().isoformat()),
                rating=item.get('rating', 0.0),
                reviews=item.get('reviews', 0),
                availability=item.get('availability', 'Unknown'),
                tags=item.get('tags', []),
                raw_data=item,
                scraped_at=datetime.datetime.now().isoformat()
            )

            # Validate item
            if self._validate_item(scraped_item):
                self.stats['items_valid'] += 1
                return scraped_item
            else:
                return None

        except Exception as e:
            logging.error(f"Item processing error: {e}")
            return None

    def _validate_item(self, item: ScrapedItem) -> bool:
        """
        Validate scraped item

        Args:
            item: ScrapedItem object

        Returns:
            True if valid
        """
        # Check required fields
        if not item.title or len(item.title) < 2:
            return False

        # Check price if present
        if item.price is not None:
            if item.price < 0:
                return False

        # Check rating if present
        if item.rating > 0:
            if not 0 <= item.rating <= 5:
                return False

        return True

    def extract_all_links(self, url: str,
                          filter_pattern: str = None) -> List[str]:
        """
        Extract all links from a page

        Args:
            url: Page URL
            filter_pattern: Regex pattern to filter links

        Returns:
            List of URLs
        """
        try:
            response = self.request_handler.get(url)
            soup = BeautifulSoup(response.content, 'html.parser')

            links = []
            for a_tag in soup.find_all('a', href=True):
                href = a_tag['href']
                full_url = urljoin(url, href)

                # Filter if pattern provided
                if filter_pattern:
                    if re.search(filter_pattern, full_url):
                        links.append(full_url)
                else:
                    links.append(full_url)

            # Remove duplicates
            links = list(set(links))

            return links

        except Exception as e:
            logging.error(f"Link extraction error: {e}")
            return []

    def extract_images(self, url: str) -> List[Dict]:
        """
        Extract all images from a page

        Args:
            url: Page URL

        Returns:
            List of image dictionaries
        """
        try:
            response = self.request_handler.get(url)
            soup = BeautifulSoup(response.content, 'html.parser')

            images = []
            for img in soup.find_all('img'):
                src = img.get('src') or img.get('data-src')
                if src:
                    full_url = urljoin(url, src)
                    alt = img.get('alt', '')
                    title = img.get('title', '')

                    images.append({
                        'url': full_url,
                        'alt': alt,
                        'title': title,
                        'width': img.get('width'),
                        'height': img.get('height')
                    })

            return images

        except Exception as e:
            logging.error(f"Image extraction error: {e}")
            return []

    def scrape_multiple_pages(self, start_urls: List[str],
                              max_pages: int = None,
                              scraper_config: ScraperConfig = None) -> List[ScrapedItem]:
        """
        Scrape multiple pages with pagination support

        Args:
            start_urls: List of starting URLs
            max_pages: Maximum pages to scrape
            scraper_config: Scraper configuration

        Returns:
            List of ScrapedItem objects
        """
        all_items = []
        pages_scraped = 0
        max_pages = max_pages or self.config.MAX_PAGES

        urls_to_scrape = start_urls.copy()
        scraped_urls = set()

        while urls_to_scrape and pages_scraped < max_pages:
            url = urls_to_scrape.pop(0)

            if url in scraped_urls:
                continue

            scraped_urls.add(url)
            pages_scraped += 1

            # Scrape the page
            items = self.scrape_url(url, scraper_config)
            all_items.extend(items)

            # Find next page links
            if scraper_config and scraper_config.pagination:
                next_links = self._get_next_page_links(url, scraper_config)
                for link in next_links:
                    if link not in scraped_urls and link not in urls_to_scrape:
                        urls_to_scrape.append(link)

            # Respect delay
            time.sleep(self.config.REQUEST_DELAY)

        print(f"\n✅ Scraped {pages_scraped} pages, found {len(all_items)} items")
        return all_items

    def _get_next_page_links(self, url: str,
                             config: ScraperConfig) -> List[str]:
        """
        Extract next page links based on configuration

        Args:
            url: Current page URL
            config: Scraper configuration

        Returns:
            List of next page URLs
        """
        try:
            response = self.request_handler.get(url)
            soup = BeautifulSoup(response.content, 'html.parser')

            next_links = []

            # Get pagination selector
            pagination_config = config.pagination
            next_selector = pagination_config.get('next_selector')
            link_selector = pagination_config.get('link_selector')
            max_pages = pagination_config.get('max_pages', 5)

            if next_selector:
                # Find next page link
                next_element = soup.select_one(next_selector)
                if next_element and next_element.get('href'):
                    href = next_element.get('href')
                    full_url = urljoin(url, href)
                    next_links.append(full_url)

            if link_selector:
                # Find all page links
                for link_element in soup.select(link_selector)[:max_pages]:
                    if link_element.get('href'):
                        href = link_element.get('href')
                        full_url = urljoin(url, href)
                        if full_url not in next_links:
                            next_links.append(full_url)

            return next_links

        except Exception as e:
            logging.error(f"Pagination error: {e}")
            return []

    def scrape_with_selenium(self, url: str, config: ScraperConfig = None) -> List[ScrapedItem]:
        """
        Scrape a page using Selenium (for JavaScript-rendered content)

        Args:
            url: URL to scrape
            config: Scraper configuration

        Returns:
            List of ScrapedItem objects
        """
        if not SELENIUM_AVAILABLE:
            logging.error("Selenium not available. Install: pip install selenium")
            return []

        try:
            print(f"🔍 Scraping with Selenium: {url}")

            # Setup Chrome options
            options = Options()
            options.add_argument('--headless')
            options.add_argument('--no-sandbox')
            options.add_argument('--disable-dev-shm-usage')
            options.add_argument('--disable-gpu')

            # Create driver
            driver = webdriver.Chrome(options=options)
            driver.get(url)

            # Wait for page to load
            WebDriverWait(driver, 10).until(
                EC.presence_of_element_located((By.TAG_NAME, "body"))
            )

            # Get page source
            html_source = driver.page_source
            driver.quit()

            # Parse with BeautifulSoup
            soup = BeautifulSoup(html_source, 'html.parser')

            # Extract items
            if config:
                items = self._extract_items_with_config(soup, config, url)
            else:
                items = self._extract_items_generic(soup, url)

            # Process items
            processed_items = []
            for item in items:
                processed_item = self._process_item(item, url)
                if processed_item:
                    processed_items.append(processed_item)

            self.stats['pages_scraped'] += 1
            self.stats['items_scraped'] += len(processed_items)

            print(f"✅ Found {len(processed_items)} items")
            return processed_items

        except TimeoutException:
            logging.error(f"Page load timeout: {url}")
            return []
        except WebDriverException as e:
            logging.error(f"WebDriver error: {e}")
            return []
        except Exception as e:
            logging.error(f"Selenium scraping error: {e}")
            return []

    def get_statistics(self) -> Dict:
        """
        Get scraping statistics

        Returns:
            Dictionary with statistics
        """
        stats = self.stats.copy()
        stats['success_rate'] = (stats['items_valid'] / stats['items_scraped'] * 100) if stats[
                                                                                             'items_scraped'] > 0 else 0
        return stats

    def clear_data(self):
        """Clear scraped data"""
        self.scraped_items = []
        self.errors = []
        self.stats = {
            'pages_scraped': 0,
            'items_scraped': 0,
            'items_valid': 0,
            'errors': 0
        }


class DataExporter:
    """
    Exports scraped data to various formats
    """

    def __init__(self, export_dir: str = Config.EXPORT_DIR):
        """
        Initialize data exporter

        Args:
            export_dir: Export directory
        """
        self.export_dir = export_dir
        os.makedirs(export_dir, exist_ok=True)

    def export_to_csv(self, items: List[ScrapedItem], filename: str = None) -> str:
        """
        Export items to CSV

        Args:
            items: List of ScrapedItem objects
            filename: Output filename

        Returns:
            Export file path
        """
        if not items:
            print("⚠️ No items to export")
            return None

        if filename is None:
            timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"scraped_data_{timestamp}.csv"

        file_path = os.path.join(self.export_dir, filename)

        try:
            # Convert to list of dictionaries
            data = [item.to_dict() for item in items]

            # Write to CSV
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                if data:
                    writer = csv.DictWriter(f, fieldnames=data[0].keys())
                    writer.writeheader()
                    writer.writerows(data)

            print(f"✅ Exported {len(items)} items to CSV: {file_path}")
            return file_path

        except Exception as e:
            print(f"❌ CSV export error: {e}")
            return None

    def export_to_json(self, items: List[ScrapedItem], filename: str = None) -> str:
        """
        Export items to JSON

        Args:
            items: List of ScrapedItem objects
            filename: Output filename

        Returns:
            Export file path
        """
        if not items:
            print("⚠️ No items to export")
            return None

        if filename is None:
            timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"scraped_data_{timestamp}.json"

        file_path = os.path.join(self.export_dir, filename)

        try:
            # Convert to list of dictionaries
            data = [item.to_dict() for item in items]

            # Write to JSON
            with open(file_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=Config.JSON_INDENT, ensure_ascii=False)

            print(f"✅ Exported {len(items)} items to JSON: {file_path}")
            return file_path

        except Exception as e:
            print(f"❌ JSON export error: {e}")
            return None

    def export_to_excel(self, items: List[ScrapedItem], filename: str = None) -> str:
        """
        Export items to Excel

        Args:
            items: List of ScrapedItem objects
            filename: Output filename

        Returns:
            Export file path
        """
        if not items:
            print("⚠️ No items to export")
            return None

        if not EXCEL_AVAILABLE:
            print("⚠️ openpyxl not available. Install: pip install openpyxl")
            return None

        if filename is None:
            timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"scraped_data_{timestamp}.xlsx"

        file_path = os.path.join(self.export_dir, filename)

        try:
            # Convert to DataFrame
            data = [item.to_dict() for item in items]
            df = pd.DataFrame(data)

            # Write to Excel
            with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
                df.to_excel(writer, sheet_name='Scraped Data', index=False)

            print(f"✅ Exported {len(items)} items to Excel: {file_path}")
            return file_path

        except Exception as e:
            print(f"❌ Excel export error: {e}")
            return None

    def export_to_database(self, items: List[ScrapedItem]) -> bool:
        """
        Export items to SQLite database

        Args:
            items: List of ScrapedItem objects

        Returns:
            True if exported successfully
        """
        if not items:
            print("⚠️ No items to export")
            return False

        try:
            db_path = Config.DB_FILE
            os.makedirs(os.path.dirname(db_path), exist_ok=True)

            conn = sqlite3.connect(db_path)
            cursor = conn.cursor()

            # Create table
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS scraped_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT,
                    title TEXT,
                    description TEXT,
                    price REAL,
                    image_url TEXT,
                    category TEXT,
                    author TEXT,
                    date TEXT,
                    rating REAL,
                    reviews INTEGER,
                    availability TEXT,
                    tags TEXT,
                    raw_data TEXT,
                    scraped_at TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            ''')

            # Insert data
            for item in items:
                cursor.execute('''
                    INSERT INTO scraped_items (
                        url, title, description, price, image_url,
                        category, author, date, rating, reviews,
                        availability, tags, raw_data, scraped_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    item.url,
                    item.title,
                    item.description,
                    item.price,
                    item.image_url,
                    item.category,
                    item.author,
                    item.date,
                    item.rating,
                    item.reviews,
                    item.availability,
                    ','.join(item.tags) if item.tags else '',
                    json.dumps(item.raw_data),
                    item.scraped_at
                ))

            conn.commit()
            conn.close()

            print(f"✅ Exported {len(items)} items to database: {db_path}")
            return True

        except Exception as e:
            print(f"❌ Database export error: {e}")
            return False

class ScraperTemplates:
    """Predefined scraper configurations for popular websites"""

    @staticmethod
    def get_amazon_config() -> ScraperConfig:
        """Amazon product scraper configuration"""
        return ScraperConfig(
            name="Amazon Products",
            base_url="https://www.amazon.com",
            start_urls=["https://www.amazon.com/bestsellers"],
            item_selector="div[data-asin]",
            fields={
                'title': {
                    'selector': 'span.a-text-normal',
                    'type': 'text',
                    'required': True
                },
                'price': {
                    'selector': 'span.a-price-whole',
                    'type': 'float',
                    'default': 0.0
                },
                'rating': {
                    'selector': 'span.a-icon-alt',
                    'type': 'float',
                    'default': 0.0
                },
                'reviews': {
                    'selector': 'span.a-size-base',
                    'type': 'int',
                    'default': 0
                },
                'image_url': {
                    'selector': 'img',
                    'type': 'image',
                    'attribute': 'src'
                },
                'availability': {
                    'selector': 'span.a-size-small',
                    'type': 'text',
                    'default': 'Unknown'
                }
            },
            pagination={
                'next_selector': 'li.a-last a',
                'link_selector': 'a',
                'max_pages': 5
            },
            auth={},
            headers={},
            cookies={},
            proxy='',
            delay=2.0
        )

    @staticmethod
    def get_news_config() -> ScraperConfig:
        """News website scraper configuration"""
        return ScraperConfig(
            name="News Articles",
            base_url="https://www.bbc.com",
            start_urls=["https://www.bbc.com/news"],
            item_selector="article",
            fields={
                'title': {
                    'selector': 'h1, h2, h3',
                    'type': 'text',
                    'required': True
                },
                'description': {
                    'selector': 'p',
                    'type': 'text',
                    'required': False
                },
                'date': {
                    'selector': 'time',
                    'type': 'text',
                    'attribute': 'datetime'
                },
                'author': {
                    'selector': '[class*="author"]',
                    'type': 'text',
                    'default': 'Unknown'
                },
                'image_url': {
                    'selector': 'img',
                    'type': 'image',
                    'attribute': 'src'
                }
            },
            pagination={
                'next_selector': 'a[rel="next"]',
                'link_selector': 'a',
                'max_pages': 3
            },
            auth={},
            headers={},
            cookies={},
            proxy='',
            delay=1.0
        )

    @staticmethod
    def get_ecommerce_config() -> ScraperConfig:
        """Generic e-commerce scraper configuration"""
        return ScraperConfig(
            name="E-commerce Products",
            base_url="https://example.com",
            start_urls=["https://example.com/products"],
            item_selector=".product-item, .product-card, article",
            fields={
                'title': {
                    'selector': '.product-title, .product-name, h2, h3',
                    'type': 'text',
                    'required': True
                },
                'description': {
                    'selector': '.product-description, .description',
                    'type': 'text'
                },
                'price': {
                    'selector': '.price, .product-price',
                    'type': 'float'
                },
                'image_url': {
                    'selector': '.product-image img, .product-img img',
                    'type': 'image',
                    'attribute': 'src'
                },
                'category': {
                    'selector': '.category, .product-category',
                    'type': 'text',
                    'default': 'General'
                }
            },
            pagination={
                'next_selector': '.next, .pagination-next a',
                'link_selector': '.pagination a',
                'max_pages': 5
            },
            auth={},
            headers={},
            cookies={},
            proxy='',
            delay=1.5
        )

    @staticmethod
    def get_custom_config() -> ScraperConfig:
        """Custom scraper configuration template"""
        return ScraperConfig(
            name="Custom Scraper",
            base_url="",
            start_urls=[],
            item_selector="",
            fields={
                'title': {
                    'selector': '',
                    'type': 'text',
                    'required': True
                },
                'description': {
                    'selector': '',
                    'type': 'text'
                },
                'url': {
                    'selector': 'a',
                    'type': 'link',
                    'attribute': 'href'
                },
                'image_url': {
                    'selector': 'img',
                    'type': 'image',
                    'attribute': 'src'
                }
            },
            pagination={
                'next_selector': '',
                'link_selector': '',
                'max_pages': 3
            },
            auth={},
            headers={},
            cookies={},
            proxy='',
            delay=1.0
        )

class CLIInterface:
    """Command-line interface for Web Scraper"""

    def __init__(self):
        """Initialize CLI interface"""
        self.scraper = WebScraperEngine()
        self.exporter = DataExporter()
        self.current_items = []
        self.templates = ScraperTemplates()

    def run(self):
        """Run the CLI interface"""
        print("\n" + "=" * 60)
        print("    🌐 WEB SCRAPER USING BEAUTIFULSOUP")
        print("=" * 60)
        print("\nType 'help' for commands, 'exit' to quit\n")

        while True:
            try:
                command = input("> ").strip().lower()

                if command == 'exit' or command == 'quit':
                    print("👋 Goodbye!")
                    break

                elif command == 'help':
                    self.show_help()

                elif command == 'scrape':
                    self.menu_scrape()

                elif command == 'scrape-amazon':
                    self.scrape_amazon()

                elif command == 'scrape-news':
                    self.scrape_news()

                elif command == 'scrape-custom':
                    self.scrape_custom()

                elif command == 'export':
                    self.menu_export()

                elif command == 'stats':
                    self.show_stats()

                elif command == 'clear':
                    self.clear_data()

                elif command == 'images':
                    self.extract_images()

                elif command == 'links':
                    self.extract_links()

                elif command == 'view':
                    self.view_items()

                else:
                    print("❌ Unknown command. Type 'help' for available commands.")

            except KeyboardInterrupt:
                print("\n👋 Goodbye!")
                break
            except Exception as e:
                print(f"❌ Error: {e}")

    def show_help(self):
        """Show help information"""
        help_text = """
        📚 Available Commands:
        ======================
        scrape              - Start interactive scraping
        scrape-amazon       - Scrape Amazon bestsellers
        scrape-news         - Scrape news articles
        scrape-custom       - Scrape with custom configuration
        export              - Export scraped data
        view                - View scraped items
        stats               - Show scraping statistics
        images              - Extract images from a URL
        links               - Extract links from a URL
        clear               - Clear scraped data
        help                - Show this help
        exit/quit           - Exit the program

        🚀 Quick Start Examples:
        ======================
        > scrape-amazon          # Scrape Amazon bestsellers
        > scrape                 # Interactive scraping
        > export                 # Export data to CSV/JSON/Excel
        > stats                  # View statistics
        """
        print(help_text)

    def menu_scrape(self):
        """Interactive scraping menu"""
        print("\n🔍 SCRAPING OPTIONS")
        print("-" * 40)
        print("1. Scrape single URL")
        print("2. Scrape multiple URLs")
        print("3. Scrape with pagination")
        print("4. Scrape with Selenium (JavaScript)")
        print("5. Back")

        choice = input("Choice: ").strip()

        if choice == '1':
            self.scrape_single_url()
        elif choice == '2':
            self.scrape_multiple_urls()
        elif choice == '3':
            self.scrape_with_pagination()
        elif choice == '4':
            self.scrape_with_selenium()
        elif choice == '5':
            return
        else:
            print("❌ Invalid choice")

    def scrape_single_url(self):
        """Scrape a single URL"""
        url = input("Enter URL to scrape: ").strip()
        if not url:
            print("❌ URL is required")
            return

        items = self.scraper.scrape_url(url)

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} items")
        else:
            print("❌ No items scraped")

    def scrape_multiple_urls(self):
        """Scrape multiple URLs"""
        print("Enter URLs (one per line, empty line to finish):")
        urls = []
        while True:
            url = input().strip()
            if not url:
                break
            urls.append(url)

        if not urls:
            print("❌ No URLs provided")
            return

        max_pages = input("Max pages to scrape (default 10): ").strip()
        max_pages = int(max_pages) if max_pages else 10

        items = self.scraper.scrape_multiple_pages(urls, max_pages)

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} items from {len(urls)} URLs")
        else:
            print("❌ No items scraped")

    def scrape_with_pagination(self):
        """Scrape with pagination"""
        url = input("Enter starting URL: ").strip()
        if not url:
            print("❌ URL is required")
            return

        selector = input("Enter item selector (CSS): ").strip()
        if not selector:
            print("❌ Selector is required")
            return

        max_pages = input("Max pages (default 5): ").strip()
        max_pages = int(max_pages) if max_pages else 5

        # Create custom config
        config = ScraperTemplates.get_custom_config()
        config.start_urls = [url]
        config.item_selector = selector
        config.pagination['max_pages'] = max_pages

        items = self.scraper.scrape_multiple_pages([url], max_pages, config)

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} items from {max_pages} pages")
        else:
            print("❌ No items scraped")

    def scrape_with_selenium(self):
        """Scrape with Selenium"""
        if not SELENIUM_AVAILABLE:
            print("❌ Selenium not available. Install: pip install selenium")
            return

        url = input("Enter URL to scrape: ").strip()
        if not url:
            print("❌ URL is required")
            return

        items = self.scraper.scrape_with_selenium(url)

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} items with Selenium")
        else:
            print("❌ No items scraped")

    def scrape_amazon(self):
        """Scrape Amazon bestsellers"""
        print("🛒 Scraping Amazon bestsellers...")

        config = ScraperTemplates.get_amazon_config()
        items = self.scraper.scrape_multiple_pages(
            config.start_urls,
            max_pages=3,
            scraper_config=config
        )

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} Amazon products")
        else:
            print("❌ No items scraped")

    def scrape_news(self):
        """Scrape news articles"""
        print("📰 Scraping news articles...")

        config = ScraperTemplates.get_news_config()
        items = self.scraper.scrape_multiple_pages(
            config.start_urls,
            max_pages=2,
            scraper_config=config
        )

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} news articles")
        else:
            print("❌ No items scraped")

    def scrape_custom(self):
        """Scrape with custom configuration"""
        print("🔧 CUSTOM SCRAPER CONFIGURATION")
        print("-" * 40)

        name = input("Scraper name: ").strip() or "Custom Scraper"
        base_url = input("Base URL: ").strip()

        if not base_url:
            print("❌ Base URL is required")
            return

        start_url = input("Start URL: ").strip()
        if not start_url:
            print("❌ Start URL is required")
            return

        selector = input("Item selector (CSS): ").strip()
        if not selector:
            print("❌ Item selector is required")
            return

        # Build field configuration
        fields = {}
        print("\nDefine fields to extract (enter empty field name to finish):")
        while True:
            field_name = input("Field name: ").strip()
            if not field_name:
                break

            field_selector = input(f"  Selector for '{field_name}': ").strip()
            field_type = input(f"  Type (text, attribute, link, image, float, int): ").strip() or "text"

            if field_type == 'attribute':
                attr = input("  Attribute name: ").strip()
                field_config = {
                    'selector': field_selector,
                    'type': 'attribute',
                    'attribute': attr
                }
            else:
                field_config = {
                    'selector': field_selector,
                    'type': field_type
                }

            required = input("  Required? (y/n): ").lower() == 'y'
            field_config['required'] = required

            fields[field_name] = field_config

        if not fields:
            print("❌ At least one field is required")
            return

        # Create config
        config = ScraperConfig(
            name=name,
            base_url=base_url,
            start_urls=[start_url],
            item_selector=selector,
            fields=fields,
            pagination={
                'next_selector': input("Next page selector: ").strip() or '',
                'link_selector': input("Page links selector: ").strip() or '',
                'max_pages': int(input("Max pages: ").strip() or 3)
            },
            auth={},
            headers={},
            cookies={},
            proxy='',
            delay=float(input("Request delay (seconds): ").strip() or 1.0)
        )

        items = self.scraper.scrape_multiple_pages(
            [start_url],
            max_pages=config.pagination['max_pages'],
            scraper_config=config
        )

        if items:
            self.current_items.extend(items)
            print(f"✅ Scraped {len(items)} items")
        else:
            print("❌ No items scraped")

    def menu_export(self):
        """Export scraped data"""
        if not self.current_items:
            print("⚠️ No data to export. Scrape some data first!")
            return

        print(f"\n📊 Export {len(self.current_items)} items")
        print("-" * 40)
        print("1. Export to CSV")
        print("2. Export to JSON")
        print("3. Export to Excel")
        print("4. Export to Database")
        print("5. Export to All Formats")
        print("6. Back")

        choice = input("Choice: ").strip()

        if choice == '1':
            self.exporter.export_to_csv(self.current_items)
        elif choice == '2':
            self.exporter.export_to_json(self.current_items)
        elif choice == '3':
            self.exporter.export_to_excel(self.current_items)
        elif choice == '4':
            self.exporter.export_to_database(self.current_items)
        elif choice == '5':
            self.exporter.export_to_csv(self.current_items)
            self.exporter.export_to_json(self.current_items)
            self.exporter.export_to_excel(self.current_items)
            self.exporter.export_to_database(self.current_items)
        elif choice == '6':
            return
        else:
            print("❌ Invalid choice")

    def view_items(self):
        """View scraped items"""
        if not self.current_items:
            print("⚠️ No items to view")
            return

        print(f"\n📋 SCRAPED ITEMS ({len(self.current_items)})")
        print("=" * 60)

        for i, item in enumerate(self.current_items[:10], 1):
            print(f"{i}. {item.title}")
            print(f"   URL: {item.url}")
            if item.price:
                print(f"   Price: ${item.price:.2f}")
            if item.rating:
                print(f"   Rating: {item.rating:.1f}/5 ({item.reviews} reviews)")
            print("-" * 40)

        if len(self.current_items) > 10:
            print(f"... and {len(self.current_items) - 10} more items")

    def show_stats(self):
        """Show scraping statistics"""
        stats = self.scraper.get_statistics()

        print("\n📊 SCRAPING STATISTICS")
        print("=" * 40)
        print(f"Pages scraped: {stats.get('pages_scraped', 0)}")
        print(f"Items scraped: {stats.get('items_scraped', 0)}")
        print(f"Valid items: {stats.get('items_valid', 0)}")
        print(f"Errors: {stats.get('errors', 0)}")
        print(f"Success rate: {stats.get('success_rate', 0):.1f}%")
        print("=" * 40)

    def clear_data(self):
        """Clear scraped data"""
        if self.current_items:
            confirm = input(f"Clear {len(self.current_items)} items? (y/n): ").lower()
            if confirm == 'y':
                self.scraper.clear_data()
                self.current_items = []
                print("✅ Data cleared")
        else:
            print("⚠️ No data to clear")

    def extract_images(self):
        """Extract images from a URL"""
        url = input("Enter URL to extract images: ").strip()
        if not url:
            print("❌ URL is required")
            return

        images = self.scraper.extract_images(url)

        if images:
            print(f"\n📸 Found {len(images)} images:")
            for i, img in enumerate(images[:10], 1):
                print(f"{i}. {img['url']}")
                if img['alt']:
                    print(f"   Alt: {img['alt']}")
            if len(images) > 10:
                print(f"... and {len(images) - 10} more images")

            # Option to download
            download = input("Download images? (y/n): ").lower()
            if download == 'y':
                for img in images:
                    filename = os.path.basename(img['url'])
                    filepath = os.path.join(Config.EXPORT_DIR, 'images', filename)
                    self.scraper.request_handler.download_file(img['url'], filepath)
                print(f"✅ Downloaded images to: {Config.EXPORT_DIR}/images/")
        else:
            print("❌ No images found")

    def extract_links(self):
        """Extract links from a URL"""
        url = input("Enter URL to extract links: ").strip()
        if not url:
            print("❌ URL is required")
            return

        filter_pattern = input("Filter pattern (regex, optional): ").strip() or None

        links = self.scraper.extract_all_links(url, filter_pattern)

        if links:
            print(f"\n🔗 Found {len(links)} links:")
            for i, link in enumerate(links[:20], 1):
                print(f"{i}. {link}")
            if len(links) > 20:
                print(f"... and {len(links) - 20} more links")
        else:
            print("❌ No links found")


def check_requirements():
    """Check if required modules are installed"""
    required = ['requests', 'beautifulsoup4', 'pandas']
    missing = []

    for module in required:
        try:
            __import__(module.replace('-', '_'))
        except ImportError:
            missing.append(module)

    if missing:
        print("\n⚠️ Missing required modules. Please install:")
        print(f"pip install {' '.join(missing)}")
        print("\nOptional modules:")
        print("pip install selenium fake-useragent lxml openpyxl")
        return False

    return True


def main():
    """Main function to start the Web Scraper"""
    print("=" * 60)
    print("    🌐 WEB SCRAPER USING BEAUTIFULSOUP")
    print("=" * 60)

    if not check_requirements():
        print("\n❌ Please install missing dependencies and try again.")
        input("\nPress Enter to exit...")
        return

    try:
        # Create necessary directories
        os.makedirs(Config.EXPORT_DIR, exist_ok=True)
        os.makedirs(os.path.dirname(Config.DB_FILE), exist_ok=True)
        os.makedirs(os.path.dirname(Config.LOG_FILE), exist_ok=True)

        # Start CLI interface
        cli = CLIInterface()
        cli.run()

    except KeyboardInterrupt:
        print("\n\n👋 Program terminated by user")
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        input("\nPress Enter to exit...")


if __name__ == "__main__":
    main()