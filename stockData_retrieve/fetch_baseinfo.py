from MongoDB_op import upsertDB_byQuery, readDB_byQuery
import ReqFetcher
from mops_crawler import MopsCrawler

#元素操作套件
from selenium.webdriver.common.by import By # By (定位網頁元素)
from selenium.webdriver.support import expected_conditions as EC # EC (配合 wait 判斷條件)
from selenium.webdriver.support.ui import Select #  Select (處理網頁下拉選單)

from dotenv import load_dotenv
import os

#環境變數
load_dotenv()

#============================
# --- 公司基本資料 ---
# 資料來源: MOPS opendata
# https://openapi.twse.com.tw/v1/opendata/t187ap03_L
# https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O
#============================
markets = [
        {"mak_type": "TWSE", "url": "https://openapi.twse.com.tw/v1/opendata/t187ap03_L"},
        {"mak_type": "OTC", "url": "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O"}
]
    
def fetch_stock_info(debug_mode=False):
    """
    抓取上市與上櫃公司清單並寫入 database
    """
    fetcher = ReqFetcher.ReqFetcher(timeout=10)
    for m in markets:
        mak_type = m["mak_type"]
        url_mak = m["url"]
        try:
            listed_data=fetcher.req_json(url_mak)
            for item in listed_data:
                sid = item.get('SecuritiesCompanyCode') or item.get('公司代號')
                mainDuty=fetch_stock_duty(sid)
                if sid and str(sid).isdigit() and len(str(sid)) == 4:
                    data_line = {
                        'sid': str(sid),
                        's_fullname': item.get('CompanyName') or item.get('公司名稱'),
                        's_name': item.get('CompanyAbbreviation') or item.get('公司簡稱'),
                        's_mainDuty':mainDuty
                    }
                        
                    query_line = {
                        'sid': str(sid)
                    }
                        
                    if debug_mode:
                        print(data_line)
                        
                    if not debug_mode:
                        # 更新資料庫
                        DB_NAME = os.environ.get("DB_NAME")
                        BASEINFO_COLLECTION = os.environ.get("BASEINFO_COLLECTION")
                        upsertDB_byQuery(DB_NAME, BASEINFO_COLLECTION, {"$set": data_line}, query_line)
                        
        except Exception as e:
            print(f"抓取{mak_type}公司清單失敗: {e}")

#============================
# --- 確認公司主要經營業務 ---
# 資料來源: https://mopsov.twse.com.tw/mops/web/t05st03
#============================

def fetch_stock_duty(sid):
    """
    根據股票編號 確認主要經營業務後 回database 更新 's_mainDuty'
    """
    #來源
    business_text=""
    # 逐筆透過 WebDriver 爬取主要業務
    with MopsCrawler(timeout=10) as crawler:
        main_window = crawler.driver.current_window_handle
        crawler.driver.get("https://mopsov.twse.com.tw/mops/web/t05st03")
        try:
            
            # 1. 定位輸入框、清空並輸入新代號
            search_input= search_input = crawler.wait.until(
                EC.element_to_be_clickable((By.ID, "co_id"))
            )
            search_input.click()
            search_input.clear()
            search_input.send_keys(str(sid))
                
            # 2. 在觸發新 AJAX 查詢前，先用 JS 把畫面上舊的表格區域清空！
            # 這樣能強迫畫面進入「等待載入」狀態，絕不會誤抓上一筆資料
            crawler.driver.execute_script(
            """
                var oldTable = document.getElementById('table01');
                if (oldTable) { oldTable.innerHTML = ''; }
            """)
                
            # 3. 觸發查詢（若點查詢按鈕更穩，也可改用按鈕 click）
            crawler.driver.execute_script("doAction(); ajax1(document.form1, 'table01');")

            # 4. 等待「主要經營業務」對應的 td 出現，且文字內容不為空
            xpath_expr = "//th[normalize-space()='主要經營業務']/following-sibling::td"

            def non_empty_element(driver):
                els = driver.find_elements(By.XPATH, xpath_expr)
                for el in els:
                    if el.text and el.text.strip():
                        return el
                return False

            element = crawler.wait.until(non_empty_element)
            business_text = element.text.strip()
            return business_text
            
        except Exception as e:
            return f"Error [{sid}]: 無法取得資料，原因可能為代碼不存在或請求遭阻擋。" 
            
            
if __name__ == "__main__":
    debug_mode=False
    fetch_stock_info(debug_mode)
            

        
        
