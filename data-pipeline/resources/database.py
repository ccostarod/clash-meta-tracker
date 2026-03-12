import duckdb
from dagster import ConfigurableResource


class DuckDBResource(ConfigurableResource):
    """
    Classe para abstrair operações de leitura e escrita no DuckDB.
    Princípio SRP - Single Responsibility Principle
    """

    database_path: str

    def _get_connection(self) -> duckdb.DuckDBPyConnection:
        """
        Método privado para instanciar a conexão com o DuckDB.
        Use ':memory:' como database_path para banco em memória.
        """
        return duckdb.connect(self.database_path)

    def execute(self, query: str, params: list | None = None) -> None:
        """
        Executa uma query DDL/DML sem retorno de dados (CREATE, INSERT, etc).
        """
        conn = self._get_connection()
        try:
            conn.execute(query, params or [])
        except Exception as e:
            print(f"Erro ao executar query no DuckDB: {e}")
            raise
        finally:
            conn.close()

    def query(self, query: str, params: list | None = None) -> list[dict]:
        """
        Executa uma query SELECT e retorna os resultados como lista de dicionários.
        """
        conn = self._get_connection()
        try:
            result = conn.execute(query, params or [])
            columns = [desc[0] for desc in result.description]
            rows = result.fetchall()
            return [dict(zip(columns, row)) for row in rows]
        except Exception as e:
            print(f"Erro ao consultar DuckDB: {e}")
            raise
        finally:
            conn.close()
