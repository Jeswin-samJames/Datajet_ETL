from llm_initilizer import *
from prompt.validation_config_prompt import *

def config_generation(input_data,input_table):
    result = llm.invoke(prompt(input_data,input_table))
    return result
