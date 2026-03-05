import asyncio
import pandas as pd
import json
import os
import hashlib
import gspread
from datetime import datetime
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []
        self.last_data_hash = ""
        self.cached_json = ""
        self.last_modified_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        # 접속 시 현재 캐싱된 데이터 전송
        if self.cached_json:
            await websocket.send_text(self.cached_json)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception as e:
                print(f"메시지 전송 오류: {e}")

    def read_gsheet_data(self):
        try:
            if not os.path.exists("credentials.json"):
                # credentials.json 파일이 없으면 에러 전송
                return True, json.dumps({"error": "사전에 credentials.json 파일이 필요합니다. (루트 디렉토리)"})

            gc = gspread.service_account(filename="credentials.json")
            sheet_url = "https://docs.google.com/spreadsheets/d/11RiY4vgXiZVykHn31PNcRLn3PpM6Hq5rzAieKe-w7d8/"
            sh = gc.open_by_url(sheet_url)
            worksheets = sh.worksheets()
            if len(worksheets) < 2:
                return True, json.dumps({"error": "구글 시트에 최소 2개의 시트가 필요합니다."})
                
            job_records = worksheets[0].get_all_records()
            comp_records = worksheets[1].get_all_records()
            
            # 해시 비교로 변경 여부 판별
            content_str = json.dumps({"j": job_records, "c": comp_records}, ensure_ascii=False)
            current_hash = hashlib.md5(content_str.encode('utf-8')).hexdigest()
            
            if current_hash == self.last_data_hash and self.cached_json:
                return False, self.cached_json # 변경사항 없음
                
            self.last_data_hash = current_hash
            self.last_modified_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            df_job = pd.DataFrame(job_records)
            df_comp = pd.DataFrame(comp_records)

            # 기업명 기준으로 정렬 (같은 기업끼리 뭉치게)
            target_col = next((c for c in df_job.columns if '기업명' in str(c) or '회사명' in str(c) or '기업' in str(c)), None)
            if target_col:
                df_job = df_job.sort_values(by=target_col, na_position='last').reset_index(drop=True)

            df_job = df_job.loc[:, ~df_job.columns.str.contains('^Unnamed', na=False)]
            df_job = df_job.drop(columns=[c for c in df_job.columns if str(c).endswith('.1') or str(c) == '정보조사.1'], errors='ignore')
            
            df_comp = df_comp.loc[:, ~df_comp.columns.str.contains('^Unnamed', na=False)]
            df_comp = df_comp.drop(columns=[c for c in df_comp.columns if str(c).endswith('.1') or str(c) == '정보조사.1'], errors='ignore')

            df_job = df_job.fillna("")
            df_comp = df_comp.fillna("")

            job_details_raw = df_job.to_dict(orient="records")
            job_details = []
            
            global_job_count = 1
            for row in job_details_raw:
                comp_name = "알수없음"
                for k, v in row.items():
                    if '기업명' in str(k) or '회사명' in str(k) or '기업' in str(k):
                        comp_name = str(v).strip()
                        break
                
                job_id = f"26F-{comp_name}-{global_job_count}"
                global_job_count += 1
                
                new_row = {"직무 고유번호": job_id}
                new_row.update(row)
                job_details.append(new_row)
                
            data = {
                "last_modified": self.last_modified_str,
                "company_info": df_comp.to_dict(orient="records"),
                "job_details": job_details
            }
            self.cached_json = json.dumps(data)
            return True, self.cached_json
            
        except Exception as e:
            import traceback
            tb = traceback.format_exc()
            print(f"구글 시트를 읽는 중 오류 발생: {e}\n{tb}")
            return True, json.dumps({"error": f"구글 시트 연동 오류: {str(e)} - 자세한 정보는 콘솔을 확인하세요."})

manager = ConnectionManager()

async def poll_google_sheet():
    while True:
        try:
            changed, result_json = manager.read_gsheet_data()
            if changed:
                await manager.broadcast(result_json)
        except Exception as e:
            print(f"Polling error: {e}")
        await asyncio.sleep(10) # 10초마다 시트 체크

@app.on_event("startup")
async def startup_event():
    # 백그라운드 태스크로 구글 시트 폴링(10초 주기) 시작
    asyncio.create_task(poll_google_sheet())
    import logging
    logging.info("Google Sheets Background Poller Started.")

@app.get("/")
async def get():
    with open("index.html", "r", encoding="utf-8") as f:
        html_content = f.read()
    return HTMLResponse(html_content)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            _ = await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
