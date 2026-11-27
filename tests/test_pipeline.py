import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from pipeline import normalize, REGION_MAP, CATEGORY_MAP, summary_checksum

class TestPipeline(unittest.TestCase):
    def setUp(self):
        self.row={'order_id':'1','order_date':'2025-01-15','region':'Мск',
                  'category':'electronics','product':'SKU-001','quantity':'2',
                  'unit_price':'199.90','discount_pct':'0.1',
                  'status':'paid','customer_id':'C0001'}

    def test_normalization_and_money(self):
        item,reason=normalize(self.row)
        self.assertEqual(reason,'ok')
        self.assertEqual(item['region'],'Москва')
        self.assertEqual(item['category'],'Электроника')
        self.assertEqual(item['year_month'],'2025-01')
        self.assertEqual(item['net_kopeks'],35982)

    def test_negative_quantity_rejected(self):
        item,reason=normalize({**self.row,'quantity':'-1'})
        self.assertIsNone(item)
        self.assertEqual(reason,'недопустимые значения')

    def test_bad_date_rejected(self):
        item,reason=normalize({**self.row,'order_date':'2025-99-99'})
        self.assertIsNone(item)
        self.assertEqual(reason,'некорректный тип/дата')

    def test_cancelled_not_counted(self):
        item,reason=normalize({**self.row,'status':'cancelled'})
        self.assertIsNone(item)
        self.assertEqual(reason,'неоплаченный/возврат')

    def test_aggregate_hash_order_independent(self):
        a={('Москва','Книги'):[2,1000],('Казань','Одежда'):[1,560]}
        b={('Казань','Одежда'):[1,560],('Москва','Книги'):[2,1000]}
        self.assertEqual(summary_checksum(a),summary_checksum(b))

if __name__=='__main__':
    unittest.main()
