# -*- coding: utf-8 -*-
"""
分布式爬虫 - 数据聚合 Reducer
基于 Hadoop MapReduce 实现数据聚合
"""

import os
import sys
import json
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CrawlReducer:
    """爬虫 Reducer 类"""

    def __init__(self):
        self.current_key = None
        self.values = []

    def reduce(self, key, values):
        """Reduce 函数 - 聚合数据"""
        price_records = []

        for value in values:
            if value.strip() == 'LINK':
                continue

            # 跳过空值
            if not value.strip():
                continue

            # 尝试解析为 JSON（价格数据）
            try:
                data = json.loads(value)
                if 'price' in data:
                    price_records.append(data)
            except:
                # 如果不是 JSON，可能是 URL（LINK）
                pass

        # 输出价格数据
        for record in price_records:
            print(json.dumps(record, ensure_ascii=False))

        return price_records

    def run(self):
        """运行 Reducer"""
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue

            # 解析输入格式: url\tjson_data 或 url\tLINK
            parts = line.split('\t', 1)

            if len(parts) != 2:
                continue

            key = parts[0]
            value = parts[1]

            # 按 key 分组
            if self.current_key and self.current_key != key:
                # 输出前一个 key 的结果
                self.reduce(self.current_key, self.values)
                self.values = []

            self.current_key = key
            self.values.append(value)

        # 处理最后一组
        if self.current_key:
            self.reduce(self.current_key, self.values)


def main():
    reducer = CrawlReducer()
    reducer.run()


if __name__ == '__main__':
    main()