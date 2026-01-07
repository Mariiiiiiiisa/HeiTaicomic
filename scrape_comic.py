import collections
import re
import os
import random
import json

import asyncio
import aiohttp
import logging
import pymongo
import aiofiles

from urllib.parse import urljoin

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s: %(message)s')

with open("E:\\python\\Project\\HenTaiComic\\headers.txt", 'r') as file:
    headers_lst = eval(file.read())

# test_url = 'https://www.wnacg.ru/photos-gallery-aid-283476.html'  # 测试例

detail_url = 'https://www.wnacg.ru/photos-gallery-aid-{}.html'  # 传入detail id

cookies = {
    'X_CACHE_KEY': '17ccb91b18725f6bc655a97ec2868b99',
    'MPIC_bnS5': 'fcc1Hpdwbn0p476KSg%2BsD%2FWlHoowJc8mBTv62DfTNDxDVEY3HVSUbu5SPJYdnafMhCd9mOL1uVl2L%2FQJiaFougPEmsc',
}

headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'zh-CN,zh;q=0.9',
    'cache-control': 'no-cache',
    'pragma': 'no-cache',
    'priority': 'u=0, i',
    'referer': 'https://www.wnacg.ru/users.html',
    'sec-ch-ua': '"Google Chrome";v="137", "Chromium";v="137", "Not/A)Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'same-origin',
    'sec-fetch-user': '?1',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36',
    # 'cookie': 'X_CACHE_KEY=17ccb91b18725f6bc655a97ec2868b99; MPIC_bnS5=fcc1Hpdwbn0p476KSg%2BsD%2FWlHoowJc8mBTv62DfTNDxDVEY3HVSUbu5SPJYdnafMhCd9mOL1uVl2L%2FQJiaFougPEmsc',
}

client = pymongo.MongoClient('mongodb://localhost:27017')
db = client['comic']
collection1 = db['comic']
collection2 = db['downloaded']

PROXY = 'http://127.0.0.1:7890'

semaphore = asyncio.Semaphore(3)

session = None

num = int(input('请输入想要爬取的数量，不少于100条'))
num = num if num < 100 else 100


async def scrape_detail(url):  # 爬取文件里的url
    logging.info('开始爬取url %s', url)
    async with semaphore:
        try:
            async with session.get(url, proxy=PROXY, headers=headers, cookies=cookies) as response:
                if response.status == 200:
                    if await response.text():
                        return await response.text()
                    else:
                        return await scrape_detail(url)
                else:
                    logging.info('响应码异常 %s', url, response.status,exc_info=True)
                    return await scrape_detail(url)
        except aiohttp.ClnentError:
            logging.info('爬取url %s 过程中出现异常', url, exc_info=True)
            random_header = random.choice(headers_lst)
            headers["user-agent"] = random_header["user-agent"]  # 随机跟换请求头
            return await scrape_detail(url)


def parse_image(text):  # 生成资源页的url
    # 1. 用正则把 JS 数组部分抓出来
    m = re.search(r'var imglist = (\[.*?\]);', text, re.S)
    if not m:
        raise ValueError('未找到 imglist')
    js_array = m.group(1)

    # 2. 把 JS 字面量改成 JSON 能解析的格式
    #    替换掉多余的反斜杠、把 key 加上双引号、把 undefined 变量 fast_img_host 当成字符串拼进去
    js_array = (js_array.replace(r'\"', '"')  # 去掉转义
                .replace("'", '"')  # 统一引号
                .replace('fast_img_host+', ''))  # 去掉fast_img_host

    # 3. 合法的 JSON
    json_str = re.sub(r'(\w+):', r'"\1":', js_array)  # 给 key 加双引号

    # 4. 解析成 Python 列表
    imglist = json.loads(json_str)

    url_lst = []
    for item in imglist:
        src = item.get('url')
        url = urljoin('https://', src)

        url_lst.append(url)
    return url_lst


async def scrape_image(url, message, page):  # 爬取资源页
    logging.info('开始爬取url: %s资源', url)
    async with semaphore:
        try:
            async with session.get(url, proxy=PROXY, headers=headers, cookies=cookies) as response:
                if response.status == 200:
                    image = await response.read()
                    if image:
                        return await save_image(image, message, page)  # 爬取完之后立刻下载，释放内存
                    else:
                        return await scrape_image(url, message, page)
                else:
                    logging.info('响应异常，响应码为%s，url为 %s', response.status, url)
                    await asyncio.sleep(1)
                    return await scrape_image(url, message, page)
        except aiohttp.ClientError:
            logging.info('爬起url %s 的过程中出现问题',url, exc_info=True)
            random_header = random.choice(headers_lst)
            headers["user-agent"] = random_header["user-agent"]  # 随机跟换请求头
            return await scrape_image(url, message, page)


async def save_image(content, message, page):  # content为内容，message是字典，包含title和id
    logging.info('开始下载')
    if not content:
        logging.info('下载失败', exc_info=True)
    else:
        title = message.get('title')
        title = modify_title(title)
        id = message.get('id')

        async with aiofiles.open('E:\\comic\\{}_{}\\{}.webp'.format(title, id, page), 'wb') as file:
            await file.write(content)


def get_data(last_id):  # 返回数列，元素为字典
    logging.info('读取数据')
    try:
        last_data = collection1.find({'id': last_id})[0]
        last_id = last_data.get('_id')
        datas = collection1.find({'_id': {'$gt': last_id}}).sort('_id', 1).limit(num)
        if datas:
            logging.info('开始检索数据')
            messages = []
            for data in datas:
                id = data.get('id')
                title = data.get('title')

                messages.append({'id': id, 'title': title})
            return messages

        else:
            logging.info('数据为空', exc_info=True)
    except Exception:
        logging.info('检索数据异常', exc_info=True)


def modify_title(title):  # 修改文件名称问题
    # 定义不允许的字符模式
    illegal_chars = r'[<>:"/\\|?*]'

    # 将非法字符替换为空格
    file_name = re.sub(illegal_chars, ' ', title)

    if "\n" in file_name:
        filename = re.sub("\n", " ", file_name)
        return filename
    else:
        return file_name


def check_message():  # 检查完成数量
    datas = list(collection2.find())
    last_data = datas[-1]
    id = last_data.get('id')
    return id


async def main():
    random_header = random.choice(headers_lst)
    headers["user-agent"] = random_header["user-agent"]  # 随机跟换请求头

    global session
    connector = aiohttp.TCPConnector(ssl=False)  # # 先关证书，排除链信任问题
    session = aiohttp.ClientSession(connector=connector)

    last_id = check_message()

    messages = get_data(last_id)

    for message in messages:
        random_header = random.choice(headers_lst)
        headers["user-agent"] = random_header["user-agent"]  # 随机跟换请求头
        id = message.get('id')
        title = message.get('title')
        title = modify_title(title)
        url = detail_url.format(id)

        try:
            os.mkdir("E:\\comic\\{}_{}".format(title, id))  # 创建文件夹
        except Exception:
            logging.info("出现异常，跳过", exc_info=True)

        html = await scrape_detail(url)
        url_lst = parse_image(html)
        url_lsts = url_lst[: -1]
        pages = len(list(url_lsts))

        scrape_tasks = [asyncio.create_task(scrape_image(url_lsts[page-1], message, page)) for page in range(1, pages+1)]
        await asyncio.gather(*scrape_tasks)

        collection2.update_one({'id': id}, {'$set': message}, upsert=True)


    await session.close()


if __name__ == '__main__':
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())