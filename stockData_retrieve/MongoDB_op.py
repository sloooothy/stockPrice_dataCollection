import os
from pymongo import MongoClient
from pymongo import UpdateOne
from pymongo.errors import ServerSelectionTimeoutError
from dotenv import load_dotenv
import pandas as pd
import re

from datetime import datetime
load_dotenv() # 這行一定要在讀取環境變數之前執行！

class MongoDB_op:
    """
    USAGE:
    with MongoDB_op() as client:
      db = client["your_database_name"]
      collection = db["your_collection_name"]
      # 在這裡執行你的操作
    # 離開 with 區塊時，會自動呼叫 __exit__ -> self.close()
    """
    def __init__(self, uri: str):
        resolved_uri = uri or os.environ.get("MONGODB_URI")
        if not resolved_uri:
          raise ValueError("找不到 MONGODB_URI 環境變數")
        self.client = MongoClient(resolved_uri)

    def close(self):
        """關閉資料庫連線物件"""
        if self.client:
            self.client.close()

        def __enter__(self):
            return self.client

        def __exit__(self, exc_type, exc_val, exc_tb):
            self.close()
            # 回傳 False（或預設 None）表示若區塊內發生例外，仍會正常往外拋出，不會被吃掉
            return False


#=====================update ==================================================================
# 寫入單筆資料 (line by line)
def write2DB_one(db_name, colleciotn_name,wr_data):
    db_client=_initDB()
    try:
        db = db_client[db_name]
        collection = db[colleciotn_name]  
        
        result=collection.insert_one(wr_data)
        # debug 透過 inserted_id 嚴格確認是否寫入成功
        if result.inserted_id:
            print(f"資料寫入成功！ MongoDB 產生的 ID: {result.inserted_id}")
        else:
            print("寫入可能失敗，未取得 inserted_id。")
    finally:
        # 關閉連線
        db_client.close()
        return True
        

# by query upsert    
def upsertDB_byQuery(db_name, colleciotn_name, wr_data, filter_query):
    db_client=_initDB()
    try:
        db = db_client[db_name]
        collection = db[colleciotn_name]  
        
        result=collection.update_one(filter_query, wr_data, upsert=True)
        # debug 透過 inserted_id 嚴格確認是否寫入成功
        # 判斷寫入結果
        '''
        if result.upserted_id:
            # 狀況 A：資料庫原本沒有，這是全新插入的
            print(f"✨ [新增成功] 建立了新文件，MongoDB ID: {result.upserted_id}")

        elif result.modified_count > 0:
            # 狀況 B：資料本來就存在，且內容有被更新
            print(f"🔄 [更新成功] 找到了舊資料，已成功更新內容（異動數: {result.modified_count}）")

        elif result.matched_count > 0:
            # 狀況 C：資料本來就存在，但你帶入的新資料跟舊資料「一模一樣」，所以沒有實際去改動它
            print(f"💤 [資料無異動] 找到相同資料，但內容無變化，略過更新。")

        else:
            # 狀況 D：理論上用了 upsert=True 不太會走到這裡，但以防萬一
            print("⚠️ 寫入狀態未知，請檢查條件。")
        '''
    finally:
        # 關閉連線
        db_client.close()
        return True
        
# DB 寫入pd frame
def writeDB_byPD(
    db_name,
    colleciotn_name,
    pdframe: pd.DataFrame,
    indexlist: list = None,
    chunk_size: int = 1000,
) -> bool:
    
    db_client = _initDB()

    try:
        if pdframe is None or pdframe.empty:
            print(f"輸入資料為空，並未寫入任何資料")
            return False

        # 若未指定，預設 sid 作為更新準則
        if not indexlist:
            indexlist = ["sid"]

        # 確認指定的欄位都存在於 DataFrame 中
        missing_cols = [col for col in indexlist if col not in pdframe.columns]
        if missing_cols:
            raise ValueError(f"DataFrame 缺少指定的 index 欄位: {missing_cols}")

        db = db_client[db_name]
        collection = db[colleciotn_name]

        records = pdframe.to_dict(orient="records")
        operations = []

        for row in records:
            # 依 indexlist 動態組裝 filter 條件
            filter_query = {}
            for col in indexlist:
                val = row[col]
                # 如果是 sid，順手去除前後空白並確保字串型別，避免比對落差
                if col == "sid" and val is not None:
                    val = str(val).strip()
                filter_query[col] = val

            operations.append(
                UpdateOne(
                    filter=filter_query,
                    update={"$set": row},
                    upsert=True,
                )
            )

        for i in range(0, len(operations), chunk_size):
            batch = operations[i : i + chunk_size]
            collection.bulk_write(batch, ordered=False)

        return True

    except Exception as e:
        print(f"寫入 DB 失敗 [{db_name}.{colleciotn_name}]: {e}")
        return False

    finally:
        if db_client is not None:
            db_client.close()
    
#=====================================================================
def _initDB():
    try:
        client = MongoClient(os.environ.get("MONGODB_URI"))
        return client
          
    except ServerSelectionTimeoutError:
         print("🛑 錯誤：ServerSelectionTimeoutError ")


#======================read ===============================================        
# DB 讀出
def readDB_byQuery(db_name, colleciotn_name, query_filter={}):
    results_list=[]
    db_client=_initDB()
    try:
        db = db_client[db_name]
        collection = db[colleciotn_name]  
        # 檢查符合條件的檔案數量
        count = collection.count_documents(query_filter)

        if count > 0:
            print(f"✅ 找到 {count} 筆資料！")
            # 再去執行 find() 把資料抓下來
            cursor = collection.find(query_filter)
            results_list = list(cursor)
        else:
            print("⚠️ 找不到任何資料。")

    finally:
        # 關閉連線
        db_client.close()
    
    return results_list

#======================read 2===============================================  



def normalize_to_yyyymmdd(date_str: str) -> str:
    """將 '20261202'、'2026-12-02' 或 '115/12/02' 統一轉成西元 8 碼 'YYYYMMDD'"""
    s = str(date_str).strip()
    if re.fullmatch(r"\d{8}", s):
        return s
    parts = re.split(r"[/-]", s)
    if len(parts) == 3:
        y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
        if y < 1911:
            y += 1911
        return f"{y:04d}{m:02d}{d:02d}"
    raise ValueError(f"無法辨識的日期格式: {date_str}")


def _roc_slash_to_yyyymmdd_expr(field_expr: str) -> dict:
    """MongoDB 表達式：把 priceDate（如 '115/12/02'）轉成西元 8 碼字串（如 '20261202'）"""
    parts = {"$split": [field_expr, "/"]}
    ad_year_str = {
        "$toString": {
            "$add": [{"$toInt": {"$arrayElemAt": [parts, 0]}}, 1911]
        }
    }
    month_str = {
        "$let": {
            "vars": {"m": {"$toString": {"$toInt": {"$arrayElemAt": [parts, 1]}}}},
            "in": {
                "$cond": [
                    {"$eq": [{"$strLenCP": "$$m"}, 1]},
                    {"$concat": ["0", "$$m"]},
                    "$$m",
                ]
            },
        }
    }
    day_str = {
        "$let": {
            "vars": {"d": {"$toString": {"$toInt": {"$arrayElemAt": [parts, 2]}}}},
            "in": {
                "$cond": [
                    {"$eq": [{"$strLenCP": "$$d"}, 1]},
                    {"$concat": ["0", "$$d"]},
                    "$$d",
                ]
            },
        }
    }
    return {"$concat": [ad_year_str, month_str, day_str]}


def query_a_join_b_close_price(
    db_name: str,
    collection_a: str,
    collection_b: str,
    notice_date_condition,   # A.noticeDate 的條件（例如 "115/12/02"、"20261202" 或 {"$gte": "20261201", "$lte": "20261202"}）
    inner_join: bool = True, # True = 只留有對到 B 的資料；False = B 沒對到時 closePrice 給 None
):
    """
    1. 用 A.noticeDate 條件先篩選 collection A
    2. 拿 A 的 sid 去 collection B 找同 sid 的資料
    3. 比對 A.noticeDate == 轉成西元8碼的 B.priceDate，取出 B.closePrice
    4. 回傳「A 的完整資料 + closePrice」
    """
    if isinstance(notice_date_condition, str):
        match_notice_date = normalize_to_yyyymmdd(notice_date_condition)
    else:
        match_notice_date = notice_date_condition
    
    #print(notice_date_condition)
    #print(match_notice_date)

    pipeline = [
        # 1. 先用 A.noticeDate 篩選 collection A
        {"$match": {"noticeDate": notice_date_condition}},

        # 2. 用 A 的 sid 去 B 找同 sid，且日期相等（A.noticeDate == B.priceDate 轉西元8碼）
        {
            "$lookup": {
                "from": collection_b,
                "let": {
                    "a_sid": "$sid",
                    "a_notice_date": "$noticeDate",
                },
                "pipeline": [
                    {
                        "$addFields": {
                            "_b_yyyymmdd": match_notice_date
                        }
                    },
                    {
                        "$match": {
                            "$expr": {
                                "$and": [
                                    {"$eq": ["$sid", "$$a_sid"]},
                                    {"$eq": ["$priceDate", match_notice_date]},
                                ]
                            }
                        }
                    },
                    {
                        "$project": {
                            "_id": 0,
                            "closePrice": 1,
                        }
                    },
                ],
                "as": "_matched_b",
            }
        },
    ]

    if inner_join:
        pipeline.append({"$match": {"_matched_b": {"$ne": []}}})

    # 3. 保留 A 完整欄位並合併 closePrice
    pipeline.extend(
        [
            {
                "$addFields": {
                    "closePrice": {
                        "$ifNull": [
                            {"$arrayElemAt": ["$_matched_b.closePrice", 0]},
                            None,
                        ]
                    }
                }
            },
            {
                "$project": {
                    "_matched_b": 0
                }
            },
        ]
    )

    db_client = _initDB()
    try:
        db = db_client[db_name]
        results = list(db[collection_a].aggregate(pipeline))
        print(f"✅ 找到 {len(results)} 筆資料！" if results else "⚠️ 找不到任何資料。")
        return results
    finally:
        db_client.close()

'''
# DB write in test
test_data={"status": "success", "message": "daily sync"}
write2DB_one("t_db", "t_collect", test_data)
'''