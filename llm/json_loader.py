#import all required modules
import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *

def json_loader(result, path, tbl_name, log):
    try:
        with open(f"{path}/{tbl_name}.json", "w") as f:
            json.dump(json.loads(result), f, indent=2)
            log.info(f"{tbl_name} validation config loaded successfully")
    except Exception as e:
        log.error(f"Error occured while loading {tbl_name} validation config")

