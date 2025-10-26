download and install prometheus	
-------------------------------	
open : https://prometheus.io/download/	
select : prometheus-3.5.0.windows-amd64.zip	

download and install grafana	
----------------------------	
open : https://grafana.com/grafana/download	
select : required OS type	
select : Download the installer (grafana-enterprise-12.1.0.windows-amd64.msi) and run it.	
	
=> after installing prometheus update premetheus.yaml file	

---****************************************************************---	
scrape_configs:	
  # The job name is added as a label `job=<job_name>` to any timeseries scraped from this config.	
  - job_name: "datajet_metrics"	
	
    # metrics_path defaults to '/metrics'	
    # scheme defaults to 'http'.	
	
    static_configs:	
      - targets: ['localhost:8000']	
       # The label name is added as a label `label_name=<label_value>` to any timeseries scraped from this config.	
        labels:	
          app: "prometheus"	
---****************************************************************---	

*************how to start api server (localhost) ? *****************
E:\Data_workbench\DataJet>python -m monitoring.api.data_endpoint	
	
*************result*************************************************

* Serving Flask app 'data_endpoint'
 * Debug mode: off
WARNING: This is a development server. Do not use it in a production deployment. Use a production WSGI server instead.
 * Running on all addresses (0.0.0.0)
 * Running on http://127.0.0.1:8000
 * Running on http://10.248.35.65:8000
Press CTRL+C to quit
06-08-2025
val tested
127.0.0.1 - - [07/Aug/2025 11:40:51] "GET /metrics HTTP/1.1" 200 -

************How to start Prometheus server?	**********************	
cd E:\prometheus-3.5.0.windows-amd64\prometheus-3.5.0.windows-amd64

.\prometheus.exe --config.file=prometheus.yml

*************how to start grafana server?**************
E:\grafana\grafana> .\bin\grafana.exe server

**********how to delete old data in prometheus*********
Remove-Item -Recurse -Force .\data\	

**********Result***************************************
E:\prometheus-3.5.0.windows-amd64\prometheus-3.5.0.windows-amd64> Remove-Item -Recurse -Force .\data\	
E:\prometheus-3.5.0.windows-amd64\prometheus-3.5.0.windows-amd64> .\prometheus.exe --config.file=prometheus.yml	
