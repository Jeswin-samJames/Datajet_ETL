from config_generator import *
from json_loader import *
from common.common_file import *

# pandas dataframe
# import pandas as pd
# df = pd.read_excel(r"E:\flight_in_operation.xlsx")
# result = df.head(1).to_json(orient='records')


def config_loader(tbl_name,result):
    try:
        result = config_generation(result,tbl_name)

        project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
        config_dir = os.path.join(project_root, "validation", "config")
        json_loader(result,config_dir,tbl_name,logging)

    except Exception as e:
        raise f"Error raised while generating config: {e}"


# if True:
#     config_loader("table_01",result)