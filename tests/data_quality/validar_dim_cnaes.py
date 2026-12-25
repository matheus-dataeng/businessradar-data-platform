
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging as log

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)


def validar_unicidade(df: DataFrame) -> None:

    logger.info("Iniciando validação de unicidade da dim_cnaes")

    resultado = (
        df.agg(
            F.count("*").alias("quantidade_registros"),
            F.countDistinct("codigo_cnae").alias("codigos_distintos")
        )
    ).first()

    assert resultado["quantidade_registros"] > 0, "A tabela dim_cnaes está vazia!"
    assert resultado["quantidade_registros"] == resultado["codigos_distintos"], "Códigos CNAE duplicados ou nulos encontrados na dim_cnaes!"
    

    logger.info("Validação de unicidade da dim_cnaes concluída com sucesso")


def main():

    logger.info("Iniciando validações da tabela dim_cnaes")

    df_dim_cnaes = spark.read.table("workspace.businessradar.dim_cnaes")

    validar_unicidade(df_dim_cnaes)

    logger.info("Todas as validações da dim_cnaes foram concluídas com sucesso")


if __name__ == "__main__":
    main()
