import pyspark.sql.functions as F
from pyspark.sql import DataFrame
import logging as log 

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def validar_unicidade(df: DataFrame) -> None:

    logger.info("Iniciando validação de unicidade da dim_empresas")

    df_validacao = (
        df.agg(
            F.count("*").alias("quantidade_registros"),
            F.countDistinct("cnpj_basico").alias("cnpjs_distintos")
        )
    ).first()

    assert df_validacao["quantidade_registros"] > 0, "Tabela dim_empresas está vazia"
    assert df_validacao["quantidade_registros"] == df_validacao["cnpjs_distintos"], "CNPJ's duplicados ou nulos encontrados na dim_empresas!"

    logger.info("Validações de unicidade realizadas na tabela dim_empresas")

def validar_integridade(df_silver_empresas: DataFrame, df_dim_empresas: DataFrame) -> None:

    logger.info("Validando integridades da tabela dim_empresas")

    quantidade_registros_ausentes = df_silver_empresas.join(
        df_dim_empresas,
        on= "cnpj_basico",
        how= "left_anti"
    ).count()

    assert quantidade_registros_ausentes == 0, f"Total de registros sem correspencia identificados: {quantidade_registros_ausentes}"

    quantidade_registros_extras = df_dim_empresas.join(
        df_silver_empresas,
        on= "cnpj_basico",
        how= "left_anti"
    ).count()

    assert quantidade_registros_extras == 0, f"Encontrados {quantidade_registros_extras} registros na dim_empresas sem correspondência na silver_empresas!"

    logger.info("Validações de integridades realizadas na tabela dim_empresas")

def validar_campos_obrigatorios(df: DataFrame) -> None:
    
    logger.info("Validando campos obrigatorios na tabela dim_empresa")

    quantidade_registros_invalidos = (
        df.filter(
            (F.col("razao_social").isNull()) | (F.trim(F.col("razao_social")) == "") 
        )
    ).count()

    if quantidade_registros_invalidos > 0:
        logger.warning(f"Alerta de qualidade: encontrados {quantidade_registros_invalidos} registros com razão social ausente na dim_empresas.")

    else:
        logger.info("Validações de campos obrigatorios na tabela dim_empresa concluidas")

def main():

    logger.info("Validando dados da tabela dim_empresas")

    df_silver_empresas = spark.read.table("workspace.businessradar.silver_empresas") 
    df_dim_empresas = spark.read.table("workspace.businessradar.dim_empresas")

    validar_unicidade(df_dim_empresas)
    validar_integridade(df_silver_empresas, df_dim_empresas)
    validar_campos_obrigatorios(df_dim_empresas)

    logger.info("Validações da tabela dim_empresas concluidas!")

if __name__ == "__main__":
    main()
















    