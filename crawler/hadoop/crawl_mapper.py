# -*- coding: utf-8 -*-
"""
分布式爬虫 - URL 抓取 Mapper
基于 Hadoop MapReduce 实现分布式网页抓取
"""

import os
import sys
import json
import time
import re
import subprocess
import traceback
from datetime import datetime
from urllib.parse import urlparse, urljoin, parse_qs
import urllib.request as urllib2
from html.parser import HTMLParser


class SafeStderr:
    """保证 stderr 写入永不因编码或并发问题抛出异常。"""

    encoding = 'utf-8'

    def __init__(self, stream=None):
        self.stream = stream

    def write(self, data):
        try:
            if data is None:
                return 0
            if not isinstance(data, str):
                data = str(data)
            os.write(2, data.encode('utf-8', errors='backslashreplace'))
            return len(data)
        except Exception:
            return 0

    def flush(self):
        try:
            if self.stream and hasattr(self.stream, 'flush'):
                self.stream.flush()
        except Exception:
            pass

    def isatty(self):
        return False


sys.stderr = SafeStderr(getattr(sys, 'stderr', None))


PRODUCT_CLASSIFICATIONS = {
    '生猪': {'外三元', '内三元', '土杂猪'},
    '仔猪': {'10公斤内三元', '15公斤内三元', '20公斤内三元', '10公斤外三元', '15公斤外三元', '20公斤外三元', '10公斤土杂猪', '15公斤土杂猪', '20公斤土杂猪'},
    '猪肉': {'白条肉', '精瘦肉'},
    '种母猪': {'长白母猪', '大白母猪', '杜洛克母猪', '二元母猪'},
    '种公猪': {'长白公猪', '大白公猪'},
}

CLASSIFICATION_TO_CATEGORY = {
    classification: category
    for category, classifications in PRODUCT_CLASSIFICATIONS.items()
    for classification in classifications
}


def emit_line(line):
    """只向 stdout 输出业务数据，避免污染 Hadoop 输出。"""
    try:
        os.write(sys.stdout.fileno(), (line + '\n').encode('utf-8', errors='replace'))
    except Exception:
        try:
            sys.stdout.write((line + '\n').encode('utf-8', errors='replace').decode('utf-8', errors='ignore'))
            sys.stdout.flush()
        except Exception:
            pass


class PriceExtractor:
    """价格提取器 - 多种方式提取价格"""

    def __init__(self):
        self.user_agent = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'

    def _normalize_product_fields(self, category, classification):
        category = self._clean_html_text(category) if category else ''
        classification = self._clean_html_text(classification) if classification else ''

        normalized_category = category if category in PRODUCT_CLASSIFICATIONS else ''

        if not classification:
            return (normalized_category or '未知'), ''

        inferred_category = CLASSIFICATION_TO_CATEGORY.get(classification)
        if inferred_category:
            return inferred_category, classification

        if normalized_category in PRODUCT_CLASSIFICATIONS and classification in PRODUCT_CLASSIFICATIONS[normalized_category]:
            return normalized_category, classification

        return (normalized_category or '未知'), ''

    def extract_from_html(self, html, url):
        """从 HTML 中提取价格数据（仅按表格价格列）。"""
        # 仅按表格列解析（日期/省市/报价地点/产品名称/分类/价格）
        row_records = self._extract_from_table_rows(html, url)
        if row_records:
            return row_records[:30]
        # 保底：页面结构轻微变化时，按价格单位关键词做最小提取
        return self._extract_price_fallback_rows(html, url)[:10]
        return []

    def _extract_price_fallback_rows(self, html, url):
        """保底提取：从行文本中提取价格单位，不依赖固定列位。"""
        records = []
        lines = re.findall(r'<tr[^>]*>(.*?)</tr>', html, re.DOTALL | re.IGNORECASE)
        for tr in lines:
            text = self._clean_html_text(tr)
            if ('元/公斤' not in text) and ('元/斤' not in text) and ('元/头' not in text):
                continue
            price, unit = self._extract_price_and_unit(text)
            if price is None:
                continue
            record = {
                'url': url,
                'date': self._extract_date(text),
                'province': '',
                'city': '',
                'county': '',
                'price': price,
                'unit': unit,
                'crawl_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'source': urlparse(url).netloc,
                'category': '未知',
                'Classification': '',
            }
            if record not in records:
                records.append(record)
        return records

    def _extract_from_table_rows(self, html, url):
        """按表格列顺序提取：日期/省市/报价地点/产品名称/分类/价格"""
        records = []
        tr_list = re.findall(r'<tr[^>]*>(.*?)</tr>', html, re.DOTALL | re.IGNORECASE)
        header_map = None

        def _norm_header(text):
            text = self._clean_html_text(text)
            return re.sub(r'\s+', '', text)

        for tr in tr_list:
            tds = re.findall(r'<t[dh][^>]*>(.*?)</t[dh]>', tr, re.DOTALL | re.IGNORECASE)
            if len(tds) < 6:
                continue

            cols = [self._clean_html_text(x) for x in tds]

            # 识别表头并记录列索引
            norm_cols = [_norm_header(x) for x in cols]
            if any('日期' in x for x in norm_cols) and any('价格' in x or '价' == x for x in norm_cols):
                header_map = {
                    'date': next((i for i, x in enumerate(norm_cols) if '日期' in x), 0),
                    'province': next((i for i, x in enumerate(norm_cols) if '省市' in x or x == '省份'), 1),
                    'county': next((i for i, x in enumerate(norm_cols) if '报价地点' in x or '地区' in x), 2),
                    'category': next((i for i, x in enumerate(norm_cols) if '产品名称' in x or x == '产品'), 3),
                    'classification': next((i for i, x in enumerate(norm_cols) if '分类' in x), 4),
                    'price': next((i for i, x in enumerate(norm_cols) if '价格' in x or x == '价' or '价格' in x.replace(' ', '')), 5),
                }
                continue

            # 没有识别到表头时按历史固定列位兜底
            if header_map is None:
                header_map = {
                    'date': 0,
                    'province': 1,
                    'county': 2,
                    'category': 3,
                    'classification': 4,
                    'price': 5,
                }

            # 索引越界保护
            price_idx = header_map['price']
            if price_idx >= len(cols):
                continue

            date_value = self._extract_date(cols[header_map['date']] if header_map['date'] < len(cols) else '')
            province_raw = cols[header_map['province']] if header_map['province'] < len(cols) else ''
            county_raw = cols[header_map['county']] if header_map['county'] < len(cols) else ''
            category_raw = cols[header_map['category']] if header_map['category'] < len(cols) else ''
            classification_raw = cols[header_map['classification']] if header_map['classification'] < len(cols) else ''

            province = self._normalize_location(province_raw)
            county = self._normalize_location(county_raw)
            category, classification = self._normalize_product_fields(category_raw, classification_raw)

            # 只从价格列提取价格
            price, unit = self._extract_price_and_unit(cols[price_idx])
            if price is None:
                continue

            record = {
                'url': url,
                'date': date_value,
                'province': province,
                'city': '',
                'county': county,
                'price': price,
                'unit': unit,
                'crawl_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'source': urlparse(url).netloc,
                'category': category,
                'Classification': classification,
            }
            if record not in records:
                records.append(record)
        return records

    def _clean_html_text(self, value):
        """清理 HTML 文本"""
        text = re.sub(r'<[^>]+>', '', value)
        text = text.replace('&nbsp;', ' ').replace('\xa0', ' ')
        return re.sub(r'\s+', ' ', text).strip()

    def _extract_price_and_unit(self, text):
        """提取价格与单位"""
        m = re.search(r'(\d+\.?\d*)', text)
        if not m:
            return None, '未知'
        price = float(m.group(1))

        if '元/头' in text:
            if not (50 <= price <= 10000):
                return None, '元/头'
            return price, '元/头'

        if '元/公斤' in text:
            if not (1 <= price <= 100):
                return None, '元/公斤'
            return price, '元/公斤'

        if not (1 <= price <= 100):
            return None, '元/斤'
        return price, '元/斤'

    def _normalize_location(self, text):
        """规范地点文本"""
        return self._clean_html_text(text)

    def _extract_date(self, text):
        """提取日期，无法识别时填未知"""
        patterns = [
            r'(20\d{2}-\d{1,2}-\d{1,2})',
            r'(20\d{2}/\d{1,2}/\d{1,2})',
            r'(20\d{2}\.\d{1,2}\.\d{1,2})',
        ]
        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                value = match.group(1)
                return value.replace('/', '-').replace('.', '-')
        return '未知'

    def _extract_county(self, text, url):
        """提取区县信息"""
        county_patterns = [
            r'([\u4e00-\u9fa5]{2,8}(?:区|县|市|镇|乡))',
        ]
        for pattern in county_patterns:
            match = re.search(pattern, text)
            if match:
                return match.group(1)
        return ''

    def _extract_city(self, text, url, province=None):
        """提取城市信息"""
        source = f"{text} {url}"

        city_patterns = [
            r'([\u4e00-\u9fa5]{2,12}(?:市|州|盟|地区))',
        ]
        for pattern in city_patterns:
            match = re.search(pattern, source)
            if match:
                return match.group(1)

        direct_admin = {
            '北京': '北京市',
            '上海': '上海市',
            '天津': '天津市',
            '重庆': '重庆市',
        }
        if province in direct_admin:
            return direct_admin[province]

        if province and province != '未知':
            # 非直辖市省份不强行拼接“市”，直接回填省级名称，避免“湖南省市”这类脏数据
            if province.endswith('省') or province.endswith('市') or province in ['内蒙古', '广西', '宁夏', '新疆', '西藏']:
                return province
            return province

        return '未知'

    def _extract_category_and_classification(self, text, url):
        """保底路径不再推断品类与分类。"""
        return '未知', ''

    def _extract_sid(self, url):
        """从 URL 中提取 s_id"""
        try:
            query = urlparse(url).query
            sid_list = parse_qs(query).get('s_id', [])
            if sid_list:
                return int(sid_list[0])
        except Exception:
            pass
        return None

    def _extract_province(self, text, url):
        """提取省份信息"""
        provinces = ['北京', '上海', '天津', '重庆', '河北', '山西', '辽宁', '吉林',
                    '黑龙江', '江苏', '浙江', '安徽', '福建', '江西', '山东', '河南',
                    '湖北', '湖南', '广东', '海南', '四川', '贵州', '云南', '陕西',
                    '甘肃', '青海', '内蒙古', '广西', '西藏', '宁夏', '新疆']

        # 从文本中提取
        for province in provinces:
            if province in text:
                return province

        return ''


class LinkExtractor(HTMLParser):
    """HTML 链接提取器"""
    def __init__(self):
        super().__init__()
        self.links = []

    def handle_starttag(self, tag, attrs):
        if tag == 'a':
            for attr, value in attrs:
                if attr == 'href' and value:
                    self.links.append(value)


class CrawlMapper:
    """爬虫 Mapper 类"""

    def __init__(self):
        self.extractor = LinkExtractor()
        self.price_extractor = PriceExtractor()
        self.user_agent = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        self.fetch_timeout = float(os.environ.get('FETCH_TIMEOUT', '8'))
        self.sleep_interval = float(os.environ.get('FETCH_SLEEP', '0'))
        self.enable_link_extraction = os.environ.get('ENABLE_LINK_EXTRACTION', '0') == '1'

        # 价格相关的关键词，用于判断是否继续抓取
        self.price_keywords = ['price', 'pig', '猪', '肉', '价', 'market', 'quote']

    def fetch_url(self, url):
        """抓取单个 URL"""
        # 优先使用 curl（与页数探测逻辑一致，兼容压缩与部分反爬策略）
        html, status = self._fetch_with_curl(url)
        if status == 200 and html:
            return html, status

        # 回退 urllib
        try:
            headers = {
                'User-Agent': self.user_agent,
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'zh-CN,zh;q=0.9',
            }

            req = urllib2.Request(url, headers=headers)
            response = urllib2.urlopen(req, timeout=self.fetch_timeout)
            raw_bytes = response.read()
            html = self._decode_html(raw_bytes, response)

            return html, response.getcode()

        except Exception as e:
            sys.stderr.write(f"拖取失败 {url}: {e}\n")
            sys.stderr.flush()
            return None, 0

    def _fetch_with_curl(self, url):
        """使用 curl 抓取页面。"""
        try:
            timeout = str(max(3, int(float(self.fetch_timeout))))
            cmd = [
                'curl', '-L', '-s', '--compressed', '-m', timeout,
                '-A', self.user_agent,
                url,
            ]
            result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=float(self.fetch_timeout) + 3)
            if result.returncode != 0 or not result.stdout:
                return None, 0

            html = self._decode_html_bytes(result.stdout)
            if not html or len(html) < 30:
                return None, 0
            return html, 200
        except Exception:
            return None, 0

    def _decode_html(self, raw_bytes, response):
        """解码网页，优先响应头声明编码，失败后回退常见中文编码"""
        # 1) 先用响应头 charset
        try:
            content_type = response.headers.get('Content-Type', '')
            match = re.search(r'charset=([\w\-]+)', content_type, re.IGNORECASE)
            if match:
                enc = match.group(1).strip().lower()
                return raw_bytes.decode(enc, errors='ignore')
        except Exception:
            pass

        # 2) 再尝试 UTF-8 / GB 系列
        decoded = self._decode_html_bytes(raw_bytes)
        if decoded:
            return decoded

        # 3) 最终兜底
        return raw_bytes.decode('utf-8', errors='ignore')

    def _decode_html_bytes(self, raw_bytes):
        """无响应头时的通用解码。"""
        for enc in ['utf-8', 'gb18030', 'gbk', 'gb2312']:
            try:
                return raw_bytes.decode(enc)
            except Exception:
                continue
        try:
            return raw_bytes.decode('utf-8', errors='ignore')
        except Exception:
            return ''

    def extract_links(self, html, base_url):
        """提取页面中的链接"""
        links = set()

        try:
            self.extractor.links = []
            self.extractor.feed(html)

            for link in self.extractor.links:
                if link.startswith('http'):
                    links.add(link)
                elif link.startswith('/'):
                    links.add(urljoin(base_url, link))
        except:
            pass

        # 过滤：优先选择价格相关链接
        filtered_links = []
        for link in links:
            link_lower = link.lower()
            # 优先选择包含价格关键词的链接
            if any(kw in link_lower for kw in self.price_keywords):
                filtered_links.insert(0, link)
            elif not any(x in link_lower for x in ['login', 'register', 'member', 'forum']):
                filtered_links.append(link)

        return filtered_links[:30]  # 限制链接数量

    def map(self, key, value):
        """Map 函数 - 处理每个 URL"""
        try:
            url = value.strip()

            outputs = self.map_url(url)
            if outputs:
                for output in outputs:
                    try:
                        emit_line(output)
                    except Exception as e:
                        sys.stderr.write(f"[EMIT_FAIL] {e}\n")
                        sys.stderr.flush()
            else:
                # 诊断：为什么没有输出
                sys.stderr.write(f"[NO_OUTPUT] {url}\n")
                sys.stderr.flush()
        except Exception as e:
            # 整个 map 过程有问题时记录下来
            sys.stderr.write(f"[MAP_ERROR] {url}: {e}\n")
            traceback.print_exc(file=sys.stderr)
            sys.stderr.flush()

    def map_url(self, url):
        """处理单个 URL，返回要输出的结果行列表"""
        outputs = []

        if not url or not url.startswith('http'):
            sys.stderr.write(f"[SKIP_INVALID_URL] {url}\n")
            sys.stderr.flush()
            return outputs

        sys.stderr.write(f"[FETCH_START] {url}\n")
        sys.stderr.flush()

        # 抓取网页
        html, status_code = self.fetch_url(url)
        
        if not html:
            sys.stderr.write(f"[FETCH_FAILED] status={status_code} {url}\n")
            sys.stderr.flush()
            return outputs
        
        sys.stderr.write(f"[FETCH_OK] {url}\n")
        sys.stderr.flush()

        if status_code == 200 and html:
            try:
                # 提取价格数据 - 整个提取过程加异常保护
                records = self.price_extractor.extract_from_html(html, url)
                sys.stderr.write(f"[EXTRACT_DONE] found {len(records)} records {url}\n")
                sys.stderr.flush()
            except Exception as e:
                sys.stderr.write(f"[EXTRACT_FAIL] {url}: {e}\n")
                traceback.print_exc(file=sys.stderr)
                sys.stderr.flush()
                records = []

            if records:
                for record in records:
                    # 输出价格数据 - 加异常保护避免特殊字符导致 json.dumps 失败
                    try:
                        json_str = json.dumps(record, ensure_ascii=False)
                        outputs.append(f"{url}\t{json_str}")
                    except Exception as e:
                        sys.stderr.write(f"[JSON_FAIL] {url}: {e}\n")
                        continue
            elif self.enable_link_extraction:
                # 没有价格数据时，输出链接用于下一轮
                links = self.extract_links(html, url)
                for link in links:
                    outputs.append(f"{link}\tLINK")

        # 控制抓取频率
        if self.sleep_interval > 0:
            time.sleep(self.sleep_interval)

        return outputs


def main():
    """Mapper 主函数 - 读取 stdin 输入并处理"""
    sys.stderr.write("[MAPPER_START]\n")
    sys.stderr.flush()
    
    try:
        mapper = CrawlMapper()
        sys.stderr.write("[MAPPER_INIT_OK]\n")
        sys.stderr.flush()
    except Exception as e:
        sys.stderr.write(f"[MAPPER_INIT_FAIL] {e}\n")
        traceback.print_exc(file=sys.stderr)
        sys.stderr.flush()
        raise

    line_count = 0
    # 读取输入
    for line in sys.stdin:
        line_count += 1
        line = line.strip()
        if not line:
            continue

        if line_count % 50 == 0:
            msg = f"[PROCESSED_LINES] {line_count}"
            sys.stderr.write(msg + "\n")
            sys.stderr.flush()

        # Hadoop Streaming 默认输入格式通常为: offset\tvalue
        # 这里需要取 value 部分，而不是前面的 offset。
        parts = line.split('\t', 1)
        url = parts[1].strip() if len(parts) == 2 else parts[0].strip()

        mapper.map(None, url)

    msg = f"[MAPPER_DONE] total_lines={line_count}"
    sys.stderr.write(msg + "\n")
    sys.stderr.flush()


if __name__ == '__main__':
    try:
        main()
    except Exception:
        traceback.print_exc(file=sys.stderr)
        sys.stderr.write("[MAPPER_CRASH]\n")
        sys.stderr.flush()
        raise