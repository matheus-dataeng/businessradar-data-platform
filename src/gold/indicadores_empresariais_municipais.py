from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging as log 

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def enriquecer_localizacao(
    df_dim_localizacao: DataFrame,
    df_silver_populacao: DataFrame
) -> DataFrame:
    
    logger.info("Relacionando tabelas dim_localizacao e silver_populacao")

    try:

        dim_localizacao = df_dim_localizacao.alias("loc")
        silver_populacao = df_silver_populacao.alias("pop")

        df_join = dim_localizacao.join(
            silver_populacao,
            on= "codigo_ibge",
            how= "left"
        )

        df_localizacao_enriquecida = (
            df_join.select(
                F.col("loc.codigo_municipio"),
                F.col("loc.codigo_ibge"),
                F.col("loc.nome_municipio"),
                F.col("loc.uf"),
                F.col("pop.populacao_estimada")
            )
        )

        logger.info("Relacionamento concluido")
    
    except Exception:
        logger.exception("Erro ao relacionar tabelas dim_localizacao e silver_populacao")
        raise

    return df_localizacao_enriquecida

def agregar_estabelecimentos(df_fato_estabelecimentos: DataFrame) -> DataFrame:

    logger.info("Agregando registros da tabela fato_estabelecimentos")

    try:

        df_estabelecimentos_por_municipio = (
            df_fato_estabelecimentos.groupBy("municipio")
            .agg(
                F.sum("qtd_estabelecimentos").alias("qtd_total_estabelecimentos"),
                F.sum("flag_ativo").alias("qtd_estabelecimentos_ativos"),
                F.sum("flag_matriz").alias("qtd_matrizes")
            )
        )

        logger.info("Agregações concluidas")

    except Exception:
        logger.exception("Erro ao agregar registros da tabela fato_estabelecimentos")
        raise

    return df_estabelecimentos_por_municipio

def integrar_indicadores(
    df_localizacao_enriquecida: DataFrame,
    df_estabelecimentos_por_municipio: DataFrame
) -> DataFrame:

    logger.info("Integrando indicadores entre as tabelas localizacao_enriquecida e estabelecimentos_por_municipio")

    try:

        df_join = df_localizacao_enriquecida.join(
            df_estabelecimentos_por_municipio,
            on= df_localizacao_enriquecida.codigo_municipio == df_estabelecimentos_por_municipio.municipio,
            how= "left"
        )

        df_indicadores_municipais = (
            df_join.select(
                "codigo_municipio",
                "codigo_ibge",
                "nome_municipio",
                "uf",
                "populacao_estimada",
                "qtd_total_estabelecimentos",
                "qtd_estabelecimentos_ativos",
                "qtd_matrizes"
            )
        )

        logger.info("Registros integrados")

    except Exception:
        logger.exception("Erro ao integrar registros entre as tabelas localizacao_enriquecida e estabelecimentos_por_municipio")
        raise

    return df_indicadores_municipais

def calcular_indicadores(df_indicadores_municipais: DataFrame) -> DataFrame:
    
    logger.info("Criando indicadores municipais")

    try:

        df_indicadores_empresariais_municipais = (
            df_indicadores_municipais.withColumn(
                "estabelecimentos_por_10mil_habitantes",
                F.when(
                    F.col("populacao_estimada") > 0,
                     F.round((F.col("qtd_total_estabelecimentos") / F.col("populacao_estimada")) * 10000, 2)
                ).otherwise(None)
            )
            .withColumn(
                "ativos_por_10mil_habitantes",
                F.when(
                    F.col("populacao_estimada") > 0,
                    F.round((F.col("qtd_estabelecimentos_ativos") / F.col("populacao_estimada")) * 10000, 2)
                ).otherwise(None)
            )
            .withColumn(
                "percentual_estabelecimentos_ativos",
                F.when(
                    F.col("qtd_total_estabelecimentos") > 0,
                    F.round((F.col("qtd_estabelecimentos_ativos") / F.col("qtd_total_estabelecimentos")) * 100, 2)
                ).otherwise(None)
            )
        )

        logger.info("Indicadores criados")

    except Exception:
        logger.exception("Erro ao criar indicadores")
        raise

    return df_indicadores_empresariais_municipais

def main():

    logger.info("Lendo tabelas silver_população, fato_estabelecimentos, dim_localizacao e iniciando criação das metricas")

    try:

        df_silver_populacao = spark.read.table("workspace.businessradar.silver_populacao")
        df_fato_estabelecimentos = spark.read.table("workspace.businessradar.fato_estabelecimentos")
        df_dim_localizacao = spark.read.table("workspace.businessradar.dim_localizacao")

        df_localizacao_enriquecida = enriquecer_localizacao(df_dim_localizacao, df_silver_populacao)
        df_estabelecimentos_por_municipio = agregar_estabelecimentos(df_fato_estabelecimentos)
        df_indicadores_municipais = integrar_indicadores(df_localizacao_enriquecida, df_estabelecimentos_por_municipio)
        df_indicadores_empresariais_municipais = calcular_indicadores(df_indicadores_municipais)

        logger.info("Iniciando gravação da indicadores_empresariais_municipais")

        df_indicadores_empresariais_municipais.write.format("delta").mode("overwrite").saveAsTable(
            "workspace.businessradar.indicadores_empresariais_municipais"
        )

        logger.info("Metricas criadas e tabela salva")

    except Exception:
        logger.exception("Falha na criação de indicadores_empresariais_municipais")
        raise

if __name__ == "__main__":
    main()



































