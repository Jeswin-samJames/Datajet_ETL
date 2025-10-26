#import all required modules
import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
from langchain_community.llms.bedrock import Bedrock
from botocore.exceptions import ClientError

class NovaDeepSeekLLM(Bedrock):
    def __init__(self, client, model_id="us.deepseek.r1-v1:0", session_id=None, **kwargs):
        default_kwargs = {
            "model_kwargs": {
                "max_tokens": 9000,
                "temperature": 0.7,
                "top_p": 0.9
            }
        }
        default_kwargs.update(kwargs)
        super().__init__(client=client, model_id=model_id, **default_kwargs)
        object.__setattr__(self, 'session_id', session_id)
        object.__setattr__(self, 'model_id', model_id)

    def _format_prompt(self, prompt: str) -> str:
        return f"<| begin▁of▁sentence |>< | User|>{prompt}<|Assistant|><think>"

    def _call(self, prompt: str, stop: list[str] = None, **kwargs) -> str:
        try:
            inf_params = {
                "max_tokens": self.model_kwargs.get("max_tokens", 9000),
                "temperature": self.model_kwargs.get("temperature", 0.7),
                "top_p": self.model_kwargs.get("top_p", 0.9)
            }
            inf_params.update(kwargs)

            payload = {
                "prompt": self._format_prompt(prompt),
                **inf_params
            }

            response = self.client.invoke_model(
                modelId=self.model_id,
                body=json.dumps(payload),
                contentType="application/json",
                accept="application/json"
            )
            response_body = json.loads(response["body"].read().decode("utf-8"))

            if "choices" in response_body and response_body["choices"]:
                generated_text = response_body["choices"][0]["text"].strip()
                if '</think>' in generated_text:
                    generated_text = generated_text.split('</think>', 1)[1].strip()

                match = re.search(r"```(?:python|plaintext|text|json)?\n?(.*?)```", generated_text, re.DOTALL)
                return match.group(1).strip() if match else generated_text
            else:
                return "No valid response from DeepSeek model."

        except ClientError as e:
            msg = f"Client error invoking model: {e}"
            return msg
        except Exception as e:
            msg = f"Unexpected error: {e}"
            return msg

llm = NovaDeepSeekLLM(bedrock_client)
