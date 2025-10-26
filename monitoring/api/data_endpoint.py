from flask import Flask, Response
import json
from monitoring.source.get_data import cnvrt_to_prometheus
from common.common_file import s3,BUCKET_NAME,FILE_KEY

app = Flask(__name__)

# create api to get the data from s3 bucket
@app.route('/metrics')
def metrics():
    obj = cnvrt_to_prometheus()
    data = obj.load_metrics_from_s3(s3, BUCKET_NAME,FILE_KEY)
    val = obj.convert_to_prometheus(data)
    
    return Response("\n".join(val), mimetype="text/plain")

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8000)

