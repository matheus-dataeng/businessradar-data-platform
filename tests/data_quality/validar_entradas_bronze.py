import logging as log
from pyspark.sql import SparkSession

log.basicConfig(
    level= log.INFO,
    format= "%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def validar_entradas_bronze(tabelas: list[str]) -> None:

    spark = SparkSession.builder.getOrCreate()

    for tabela in tabelas:

        logger.info(f"Validando existencia e dados da tabela: {tabela}")

        tabela_completa = f"workspace.businessradar.{tabela}"

        assert spark.catalog.tableExists(tabela_completa), f"Erro de validação: A tabela '{tabela}' não foi encontrada no catálogo."
        df = spark.read.table(tabela_completa)

        assert not df.isEmpty(), f"Erro de validação: A tabela '{tabela}' está vazia"

def main():

    logger.info("Iniciando validação das tabelas de entrada da camada bronze")

    tabelas = ["bronze_cnaes", "bronze_empresas", "bronze_estabelecimentos", "bronze_municipios", "bronze_populacao", "bronze_simples"]

    validar_entradas_bronze(tabelas)

    logger.info("Validação das entradas bronze concluída com sucesso!")

if __name__ == "__main__":
    main()