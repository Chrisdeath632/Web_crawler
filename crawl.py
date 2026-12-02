import asyncio
from typing import TypedDict
from urllib.parse import urljoin, urlsplit

import aiohttp
import requests
from bs4 import BeautifulSoup, Tag


class PageData(TypedDict):
    url: str
    heading: str
    first_paragraph: str
    outgoing_links: list[str]
    image_urls: list[str]

class AsyncCrawler:
    def __init__(
        self,
        base_url,
        max_concurrency,
        max_pages,
    ) -> None:
        self.base_url = base_url
        self.base_domain = urlsplit(base_url).netloc
        self.page_data = {}
        self.visited = set()
        self.lock = asyncio.Lock()
        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.session = None
        self.all_tasks = set()
        self.should_stop = False
        self.max_pages = max_pages



    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.session.close()

    async def add_page_visit(self, normalized_url):
        async with self.lock:
            if self.should_stop == True:
                return False
            if len(self.visited) >= self.max_pages:
                self.should_stop = True
                print("Reached maximum number of pages to crawl.")
                return False
            if normalized_url in self.visited:
                return False
            else:
                self.visited.add(normalized_url)
                return True

    async def get_html(self, url):
        try:
            async with self.session.get(url, headers={"User-Agent": "BootCrawler/1.0"}) as response:
                if response.status >= 400:
                    raise Exception(f"Error: {response.status}")
                elif "text/html" not in response.headers.get("content-type", ""):
                    raise Exception(f"not the right type: {response.headers['content-type']}")
                else:
                    return await response.text()

        except Exception as e:
            print(e)
            raise Exception(f"Error: {e}")



    async def crawl_page(self, current_url):
        if self.should_stop == True:
            return
        if current_url is None:
            current_url = self.base_url
        c_parts = urlsplit(current_url)
        if c_parts.hostname != self.base_domain:
            return
        norm_curl = normalize_url(current_url)
        apv = await self.add_page_visit(norm_curl)
        if apv == False:
            return
        if norm_curl in self.page_data:
            return
        async with self.semaphore:
            try:
                curl_html = await self.get_html(current_url)
            except Exception:
                return
            print(f"crawling {current_url}")
            async with self.lock:
                self.page_data[norm_curl] = extract_page_data(curl_html, current_url)
        tasks = []
        for a in self.page_data[norm_curl]["outgoing_links"]:
            task = asyncio.create_task(self.crawl_page(a))
            self.all_tasks.add(task)
            tasks.append(task)
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                self.all_tasks.discard(task)
        return self.page_data

    async def crawl(self):
        await self.crawl_page(self.base_url)
        return self.page_data



def normalize_url(input_url):
    s_url = urlsplit(input_url)
    a_url = s_url.netloc + s_url.path.rstrip("/")
    return a_url

def get_heading_from_html(html: str) -> str:
    soup = BeautifulSoup(html, 'html.parser')
    h_tag = soup.find("h1")
    if not soup.find("h1"):
        h_tag = soup.find("h2")
    return h_tag.get_text(strip=True) if isinstance(h_tag, Tag) else ""

def get_first_paragraph_from_html(html:str) -> str:
    soup = BeautifulSoup(html, 'html.parser')
    h_tag = soup.find("p")
    if soup.find("main"):
        h_tag = soup.find("main").find("p")
    return h_tag.get_text(strip=True) if isinstance(h_tag, Tag) else ""

def get_urls_from_html(html, base_url):
    join = []
    soup = BeautifulSoup(html, 'html.parser')
    h_tag = soup.find_all("a")
    for a in h_tag:
        l_tag = a.get("href")
        join.append(urljoin(base_url, l_tag))
    return join

def get_images_from_html(html, base_url):
    join = []
    soup = BeautifulSoup(html, 'html.parser')
    h_tag = soup.find_all("img")
    for a in h_tag:
        l_tag = a.get("src")
        join.append(urljoin(base_url, l_tag))
    return join

def extract_page_data(html: str, page_url: str):
    dict = PageData(
        url=normalize_url(page_url),
        heading=get_heading_from_html(html),
        first_paragraph=get_first_paragraph_from_html(html),
        outgoing_links=get_urls_from_html(html, page_url),
        image_urls=get_images_from_html(html, page_url),
    )
    return dict

async def crawl_site_async(base_url, max_concurrency, max_pages):
    async with AsyncCrawler(base_url, max_concurrency, max_pages) as crawler:
        return await crawler.crawl()


'''def get_html(self, url):
    try:
        r = requests.get(url, headers={"User-Agent": "BootCrawler/1.0"})
    except Exception as e:
        raise Exception(f"Error: {e}")

    if r.status_code >= 400:
        raise Exception(f"Error: {r.status_code}")
    elif "text/html" not in r.headers.get("content-type", ""):
        raise Exception(f"not the right type: {r.headers['content-type']}")
    else:
        return r.text

def crawl_page(self, base_url, current_url=None, page_data=None):
    if current_url is None:
        current_url = base_url
    if page_data is None:
        page_data = {}
    c_parts = urlsplit(current_url)
    b_parts = urlsplit(base_url)
    if c_parts.hostname != b_parts.hostname:
        return
    norm_curl = normalize_url(current_url)
    if norm_curl in page_data:
        return
    curl_html = get_html(current_url)
    print("extracting page data.")
    page_data[norm_curl] = extract_page_data(curl_html, current_url)
    for a in page_data[norm_curl]["outgoing_links"]:
        crawl_page(base_url, a, page_data)
    return page_data'''
