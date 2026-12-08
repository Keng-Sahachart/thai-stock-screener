import os
from dotenv import load_dotenv
load_dotenv()

args_Investor = {
                    "app_id": os.getenv("app_id"),
                    "app_secret": os.getenv("app_secret"),
                    "broker_id": "023",
                    "app_code": "ALGO_EQ",
#                     "broker_id":"SANDBOX",
#                     "app_code":"SANDBOX",
                    "is_auto_queue": False 
}


def reload_investor_args() -> dict:
    """โหลดค่า app_id / app_secret จาก .env ใหม่และอัปเดต args_Investor ใน Memory ทันที"""
    load_dotenv(override=True)
    args_Investor["app_id"] = os.getenv("app_id")
    args_Investor["app_secret"] = os.getenv("app_secret")
    return args_Investor

# postgresqldb_args = {
#     'database': os.getenv("posql_db"),
#     'user': os.getenv("posql_u"),
#     'password': os.getenv("posql_p"),
#     'host': os.getenv("posql_h"),
#     'port': "5432"
# }

postgresqldb_args = {
    'host': os.getenv("posql_host"),
    # 'host': '192.168.1.124',
    'port': os.getenv("posql_port"),
    'database': os.getenv("posql_db"),
    'user': os.getenv("posql_user"),
    'password': os.getenv("posql_password"),
}

# sqlSvr_args = {
#     'server': 'stockGoldenCross',
#     'database': 'stockBotTrade',
#     'username': 'sa',
#     'password': 'P@ssw0rd@Sql',
#     'driver': 'ODBC Driver 17 for SQL Server'
# }