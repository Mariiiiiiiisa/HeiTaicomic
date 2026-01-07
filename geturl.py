import re
import random

import asyncio
import aiohttp
import logging

from motor.motor_asyncio import AsyncIOMotorClient
from urllib.parse import urljoin
from bs4 import BeautifulSoup

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s: %(message)s')

fav_url = 'https://www.wnacg.ru/users-users_fav.html'
base_url = 'https://www.wnacg.ru/users-users_fav-page-{}-c-1702300.html'
domain = 'https://www.wnacg.ru'

with open('E:\\python\\Project\\HenTaiComic\\headers.txt', 'r') as file:
    headers_lst = eval(file.read())

cookies = {
    'X_CACHE_KEY': '17ccb91b18725f6bc655a97ec2868b99',
    'MPIC_bnS5': '14a12NBU5rz9HodYIcAz86m6nB976ujt4UTWeUYbNB5zuhNRxDdnHdtaruh0igIZQqL3PCa52zkIiQVA5FHcupPsXzY',
}

headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'zh-CN,zh;q=0.9',
    'cache-control': 'no-cache',
    'pragma': 'no-cache',
    'priority': 'u=0, i',
    'referer': 'https://www.wnacg.ru/users-users_fav.html',
    'sec-ch-ua': '"Chromium";v="140", "Not=A?Brand";v="24", "Google Chrome";v="140"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'same-origin',
    'sec-fetch-user': '?1',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36',
    # 'cookie': 'X_CACHE_KEY=17ccb91b18725f6bc655a97ec2868b99; MPIC_bnS5=92e3HJmvCzJwReNj%2B2w0WtmLvmgjBT4eH%2BfoMQBxh7PaZjYI5U8B8QeKhyubLdyYWwFFrCM0k0UVcU%2BAhChh9yAJjMU',
}

PROXY = 'http://127.0.0.1:7890'  # 代理地址


client = AsyncIOMotorClient('mongodb://localhost:27017')
db = client['comic']
collection = db['comic']

semaphore = asyncio.Semaphore(5)

session = None


async def parse_fav(url):
    href = '/users-users_fav-c-1702300.html'
    url = urljoin(domain, href)  # 返回default书架url https://www.wnacg.ru/users-users_fav-page-{}-c-1459456.html

    html2 = await scrape_page(url)
    soup2 = BeautifulSoup(html2, 'lxml')
    last_page = soup2.select('.block-pagination a')[4]
    pages = re.findall(r'page-(\d+)-c-', str(last_page))[0]

    base_urls = []
    for page in range(1, int(pages)+1):
        base_url = re.sub(r'(users-users_fav)-c-(\d+)\.html', r'\1-page-{}-c-\2.html', url).format(page)
        base_urls.append(base_url)

    return base_urls  #url列表



async def scrape_page(url):
    logging.info('开始爬取url: %s', url)
    async with semaphore:
        try:
            async with session.get(url, headers=headers, cookies=cookies, proxy=PROXY) as response:
                if response.status == 200:
                    html = await response.text()
                    return html
                else:
                    logging.info('爬取url %s 的过程中响应异常，响应码为 %s', url, response.status, exc_info=True)
        except Exception:
            logging.info('爬取url %s 出现异常', url, exc_info=True)
            return await scrape_page(url)


def parse_page(html):
    try:
        soup = BeautifulSoup(html, 'lxml')
        items = soup.select('.itemImg a')

        messages = []
        for item in items:  # one page of 12 episode
            message = {}
            href = item.get('href')

            message['id'] = re.findall(r'\d+', href)[0]  # id
            message['title'] = item.get('title')  # title
            message['url'] = urljoin(domain, href)  # url

            messages.append(message)
        return messages
    except Exception:
        logging.info('解析page过程中出现异常， %s', html, exc_info=True)


async def save_data(datas):
    try:
        for data in datas:
            logging.info('开始存储data %s', data)
            if data:
                await collection.update_one({'id': data['id']}, {'$set': data}, upsert=True)
    except Exception:
        logging.info('数据存储异常，%s', datas, exc_info=True)


async def main():
    random_header = random.choice(headers_lst)
    headers["user-agent"] = random_header["user-agent"]  # 随机跟换请求头

    global session
    connector = aiohttp.TCPConnector(ssl=False)
    session = aiohttp.ClientSession(connector=connector)

    page_urls = await parse_fav(fav_url)

    scrape_pages_tasks = [asyncio.create_task(scrape_page(page_url)) for page_url in page_urls]
    results_pages_html = await asyncio.gather(*scrape_pages_tasks)  # return a list about page html

    for page_html in results_pages_html:
        page_datas = parse_page(page_html)  # return a message generator

        await save_data(page_datas)

    await session.close()


if __name__ == '__main__':
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())