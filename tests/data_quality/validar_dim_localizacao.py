from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging as log 

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def validar_unicidade(df: DataFrame) -> None:

    logger.info("Iniciando validação de unicidade da dim_localizacao")

    df_unicidade = (
        df.agg(
            F.count("*").alias("quantidade_registros"),
            F.countDistinct("codigo_municipio").alias("codigos_distintos")

        )
    ).first()

    assert df_unicidade["quantidade_registros"] > 0, "Tabela dim_localizacao está vazia"
    assert df_unicidade["quantidade_registros"] == df_unicidade["codigos_distintos"], "Códigos municipais duplicados ou nulos encontrados na dim_localizacao!"
    
    logger.info("Validações de unicidade realizadas na tabela dim_localizacao")
    
    
def validar_exterior(df: DataFrame) -> None:

    logger.info("Verificando valores nulos de codigo_ibge e exceção EXTERIOR")
    
    df_exterior_nulo = (
        df.filter(
            (F.col("codigo_municipio") == "9707") & (F.col("codigo_ibge").isNull())
        )
    ).count()

    assert df_exterior_nulo == 1, "O registro EXTERIOR (9707) deve possuir codigo_ibge nulo!"
    
    df_exterior_total = (
        df.filter(F.col("codigo_municipio") == "9707")
    ).count()

    assert df_exterior_total == 1, "Deve existir exatamente um registro para o código municipal 9707!"

    df_outros_nulos = df.filter(
        (F.col("codigo_municipio") != "9707") & (F.col("codigo_ibge").isNull())
    ).count()

    assert df_outros_nulos == 0, f"Encontrados {df_outros_nulos} registros com codigo_ibge nulo fora da exceção EXTERIOR (9707)!"

    logger.info("Validações do registro EXTERIOR concluídas com sucesso")


def main():

    logger.info("Validando dados da tabela dim_localizacao")

    df_dim_localizacao = spark.read.table("workspace.businessradar.dim_localizacao")

    validar_unicidade(df_dim_localizacao)
    validar_exterior(df_dim_localizacao)

    logger.info("Validações da tabela dim_localizacao concluidas!")

if __name__ == "__main__":
    main()







