from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging as log 

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def validar_unicidade(df: DataFrame) -> None:

    logger.info("Validando unicidade na tabela indicadores_empresariais_municipais")

    df_unicidade = (
        df.agg(
            F.count("*").alias("quantidade_registros"),
            F.countDistinct("codigo_municipio").alias("codigos_distintos")
        )
    ).first()

    assert df_unicidade["quantidade_registros"] > 0, "Tabela indicadores_empresariais_municipais está vazia"
    assert df_unicidade["quantidade_registros"] == df_unicidade["codigos_distintos"], "Codigos de municipios nulos ou duplicados encontrados na tabela indicadores_empresariais_municipais"
    
    logger.info("Validações de unicidade da tabela indicadores_empresariais_municipais concluídas com sucesso")

def validar_integridade(df_indicadores_empresariais_municipais: DataFrame, df_dim_localizacao: DataFrame) -> None:

    logger.info("Validando integridade da tabela indicadores_empresariais_municipais")

    quantidade_localizacoes_ausentes = df_dim_localizacao.join(
        df_indicadores_empresariais_municipais,
        on= "codigo_municipio",
        how= "left_anti"
    ).count()

    quantidade_localizacoes_extras = df_indicadores_empresariais_municipais.join(
        df_dim_localizacao,
        on= "codigo_municipio",
        how= "left_anti"
    ).count()

    assert quantidade_localizacoes_ausentes == 0, f"Encontradas {quantidade_localizacoes_ausentes} localizações da dim_localizacao ausentes na tabela indicadores_empresariais_municipais!"

    assert quantidade_localizacoes_extras == 0, f"Encontradas {quantidade_localizacoes_extras} localizações na tabela indicadores_empresariais_municipais sem correspondência na dim_localizacao!"

    logger.info("Validações de integridade da tabela indicadores_empresariais_municipais concluídas com sucesso")

def validar_populacao(df: DataFrame) -> None:

    logger.info("Validando dados populacionais da tabela indicadores_empresariais_municipais")  

    validacao_populacional = (
        df.agg(
            F.sum(
                F.when(
                    ((F.col("codigo_municipio") != "9707") & ((F.col("populacao_estimada") <=0) | (F.col("populacao_estimada").isNull()))), 1
                ).otherwise(0)
            ).alias("populacoes_invalidas"),

            F.sum(
                F.when(
                    ((F.col("codigo_municipio") == "9707") & (F.col("populacao_estimada").isNotNull())), 1        
                ).otherwise(0)
            ).alias("populacoes_exterior_invalidas")
        )
    ).first()

    assert validacao_populacional["populacoes_invalidas"] == 0, f"Encontrados {validacao_populacional['populacoes_invalidas']} municípios brasileiros com população nula, igual a zero ou negativa!"

    assert validacao_populacional["populacoes_exterior_invalidas"] == 0, f"Encontrados {validacao_populacional['populacoes_exterior_invalidas']} registros referentes ao Exterior com população não nula!"

    logger.info("Validações populacionais da tabela indicadores_empresariais_municipais concluídas com sucesso")

def validar_consistencia(df: DataFrame) -> None:

    logger.info("Validando a consistência dos indicadores da tabela indicadores_empresariais_municipais")

    percentual_ativos_esperado = (
        F.when(
            F.col("qtd_total_estabelecimentos") > 0,
            F.round((F.col("qtd_estabelecimentos_ativos") / F.col("qtd_total_estabelecimentos")) * 100, 2)
        ).otherwise(None)
    )

    densidade_estabelecimentos_esperada = (
        F.when(
            F.col("populacao_estimada") > 0,
            F.round((F.col("qtd_total_estabelecimentos") / F.col("populacao_estimada")) * 10000, 2)
        ).otherwise(None)
    )

    densidade_ativos_esperada = (
        F.when(
            F.col("populacao_estimada") > 0,
            F.round((F.col("qtd_estabelecimentos_ativos") / F.col("populacao_estimada")) * 10000, 2)
        ).otherwise(None)
    )

    validacao_consistencia = (
        df.agg(
            F.sum(
                F.when(
                    (F.col("qtd_estabelecimentos_ativos") > F.col("qtd_total_estabelecimentos")), 1
                ).otherwise(0)
            ).alias("municipios_com_ativos_acima_do_total"),

            F.sum(
                F.when(
                    (F.col("qtd_matrizes") > F.col("qtd_total_estabelecimentos")), 1
                ).otherwise(0)
            ).alias("municipios_com_matrizes_acima_do_total"),

            F.sum(
                F.when(
                    ((F.col("qtd_total_estabelecimentos") == 0) & F.col("percentual_estabelecimentos_ativos").isNotNull()), 1
                ).otherwise(0)
            ).alias("municipios_sem_estabelecimentos_com_percentual"),

            F.sum(
                F.when(
                    (F.col("qtd_total_estabelecimentos") > 0) &
                    (F.col("percentual_estabelecimentos_ativos").isNull() | percentual_ativos_esperado.isNull() | (
                        F.col("percentual_estabelecimentos_ativos") != percentual_ativos_esperado)), 1
                ).otherwise(0)
            ).alias("municipios_com_percentual_divergente"),
            
            F.sum(
                F.when(
                       (F.col("qtd_total_estabelecimentos").isNull() | (F.col("qtd_total_estabelecimentos") < 0)) |
                       (F.col("qtd_estabelecimentos_ativos").isNull() | (F.col("qtd_estabelecimentos_ativos") < 0)) |
                       (F.col("qtd_matrizes").isNull() | (F.col("qtd_matrizes") < 0)), 1
                ).otherwise(0)
            ).alias("municipios_com_quantidades_invalidas"),

            F.sum(
                F.when(
                    (F.col("populacao_estimada") > 0) & (
                        F.col("estabelecimentos_por_10mil_habitantes").isNull() |
                        (F.col("estabelecimentos_por_10mil_habitantes") != densidade_estabelecimentos_esperada) |
                        densidade_estabelecimentos_esperada.isNull()
                    ), 1
                ).otherwise(0)
            ).alias("municipios_com_densidade_total_divergente"),

            F.sum(
                F.when(
                    (F.col("populacao_estimada") > 0) & (
                        F.col("ativos_por_10mil_habitantes").isNull() |
                        (F.col("ativos_por_10mil_habitantes") != densidade_ativos_esperada) |
                        densidade_ativos_esperada.isNull()
                    ), 1
                ).otherwise(0)
            ).alias("municipios_com_densidade_ativos_divergente"),

            F.sum(
                F.when(
                    ((F.col("codigo_municipio") == "9707") & (
                    F.col("estabelecimentos_por_10mil_habitantes").isNotNull() | F.col("ativos_por_10mil_habitantes").isNotNull()
                )), 1
              ).otherwise(0)
            ).alias("exterior_com_densidades_invalidas")
        )

    ).first()

    qtd_municipios_invalidos = validacao_consistencia["municipios_com_ativos_acima_do_total"]
    qtd_municipios_com_matrizes_acima_do_total = validacao_consistencia["municipios_com_matrizes_acima_do_total"]
    qtd_percentuais_invalidos = validacao_consistencia["municipios_sem_estabelecimentos_com_percentual"]
    qtd_percentuais_divergentes = validacao_consistencia["municipios_com_percentual_divergente"]
    qtd_municipios_com_quantidades_invalidas = validacao_consistencia["municipios_com_quantidades_invalidas"]
    qtd_densidades_totais_divergentes = validacao_consistencia["municipios_com_densidade_total_divergente"]
    qtd_densidades_ativos_divergentes = validacao_consistencia["municipios_com_densidade_ativos_divergente"]
    qtd_densidades_exterior_invalidas = validacao_consistencia["exterior_com_densidades_invalidas"]

    assert qtd_municipios_invalidos == 0, f"{qtd_municipios_invalidos} município(s) com mais estabelecimentos ativos que o total."
    
    assert qtd_municipios_com_matrizes_acima_do_total == 0, f"{qtd_municipios_com_matrizes_acima_do_total} município(s) com mais matrizes que o total de estabelecimentos."

    assert qtd_percentuais_invalidos == 0, f"{qtd_percentuais_invalidos} município(s) com percentual de ativos mesmo sem estabelecimentos."
    
    assert qtd_percentuais_divergentes == 0, f"{qtd_percentuais_divergentes} município(s) com percentual de ativos faltando ou errado."

    assert qtd_municipios_com_quantidades_invalidas == 0,  f"{qtd_municipios_com_quantidades_invalidas} município(s) com quantidades nulas ou negativas."

    assert qtd_densidades_totais_divergentes == 0, f"{qtd_densidades_totais_divergentes} município(s) com densidade total faltando ou errada."
    
    assert qtd_densidades_ativos_divergentes == 0, f"{qtd_densidades_ativos_divergentes} município(s) com densidade de ativos faltando ou errada."

    assert qtd_densidades_exterior_invalidas == 0, f"{qtd_densidades_exterior_invalidas} registro(s) do Exterior com densidade não nula."

    logger.info("Validação de consistência da tabela indicadores_empresariais_municipais concluída com sucesso")

def main() -> None:

    logger.info("Iniciando as validações de qualidade da tabela indicadores_empresariais_municipais")

    df_indicadores_empresariais_municipais = spark.read.table("workspace.businessradar.indicadores_empresariais_municipais")
    df_dim_localizacao = spark.read.table("workspace.businessradar.dim_localizacao")

    validar_unicidade(df_indicadores_empresariais_municipais)
    validar_integridade(df_indicadores_empresariais_municipais, df_dim_localizacao)
    validar_populacao(df_indicadores_empresariais_municipais)
    validar_consistencia(df_indicadores_empresariais_municipais)

    logger.info("Todas as validações de qualidade da tabela indicadores_empresariais_municipais foram concluídas com sucesso")

if __name__ == "__main__":
    main()




















