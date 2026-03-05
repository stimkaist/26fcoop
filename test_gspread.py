import gspread
import traceback

try:
    gc = gspread.service_account('credentials.json')
    sh = gc.open_by_key('11RiY4vgXiZVykHn31PNcRLn3PpM6Hq5rzAieKe-w7d8')
    print(sh.worksheets())
except Exception as e:
    print(traceback.format_exc())
    print('EX:', type(e), str(e))
