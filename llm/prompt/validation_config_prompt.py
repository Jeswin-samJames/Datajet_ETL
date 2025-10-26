def prompt(input_data,table_name):
    return f"""
    You are a data engineer and Python developer. 
    
    Create a **validation configuration JSON structure** for the following DataFrame input use all columns:
    Table Name : {table_name}
    Input Data (JSON format):
    
    {input_data}
    
    Output JSON structure example:
    
    {{
      "table name": {{
        "validation": ["data_length", "not_null", "custom_check"],
    
        "not_null": [
          "column1",
          "column2"
        ],
    
        "data_length": {{
          "column1": length,
          "column2": length
        }},
    
        "custom_check": {{
          "column2": {{
            "type": "allowed_values",
            "values": ["val1", "val2","val3"...]
          }}
        }}
      }}
    }}
    
    Now generate a validation config JSON similar to this format using the provided input data.
    
    """
