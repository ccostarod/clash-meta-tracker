import io
import json

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from dagster import ConfigurableResource


class MinioStorageResource(ConfigurableResource):
    """
    Classe para abstrair operações de escrita e leitura no minIO (Lakehouse).
    Príncipio SRP - Single responsibility Principle
    """

    endpoint_url: str
    access_key: str
    secret_key: str

    def _get_client(self):
        """
        Método privado para instanciar o client Boto3
        """
        return boto3.client(
            "s3",
            endpoint_url = self.endpoint_url,
            aws_access_key_id = self.access_key,
            aws_secret_access_key = self.secret_key,
            config = Config(signature_version="s3v4")
        )
    
    def put_json(self, bucket: str, key: str, data: dict | list):
        """
        Salva um dicionário ou lista Python como arquivo JSON no MinIO.
        """
        client = self._get_client()

        json_data = json.dumps(data, indent=4, ensure_ascii=True)
        data_stream = io.BytesIO(json_data.encode("utf-8"))

        try:
            client.put_object(
                Bucket = bucket,
                Key = key,
                Body = data_stream,
                ContentType = "application/json"
            )
            return True
        except Exception as e:
            print(f"Erro ao salvar no minIO: {e}")
            raise
    
    def create_bucket(self, bucket: str):
        """Garante que o bucket de destino exista antes da ingestão."""
        client = self._get_client()
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                client.create_bucket(Bucket=bucket)
                print(f"Bucket {bucket} criado com sucesso")
            else:
                raise

# TODO: implementar get_json e list_objects para a silver layer