from pyspark.sql import DataFrame
import pyspark.sql.functions as F
import logging as log 

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s / %(levelname)s / %(message)s / %(name)s"
)

logger = log.getLogger(__name__)

def validar_unicidade(df: DataFrame) -> None:

    logger.info("Validadndo unicidade na tabela fato_estabelecimentos")

    df_unicidade = (
        df.agg(
            F.count("*").alias("quantidade_registros"),
            F.countDistinct("cnpj_completo").alias("cnpj_distintos")
        )
    ).first()

    assert df_unicidade["quantidade_registros"] > 0, "Tabela fato_estabelecimentos está vazia"
    assert df_unicidade["quantidade_registros"] == df_unicidade["cnpj_distintos"], "CNPJ's duplicados ou nulos encontrados na fato_estabelecimentos!"

    logger.info("Validações de unicidade realizadas na tabela fato_estabelecimentos")

def validar_valores_permitidos(df: DataFrame) -> None:

    logger.info("Validando valores permitidos na tabela fato_estabelecimentos")

    flags = ["flag_matriz", "flag_ativo"]
    expressoes = []

    for flag in flags:
        valores_flags = (
                F.sum(F.when((~F.col(flag).isin(0, 1)) | (F.col(flag).isNull()) , 1).otherwise(0)).alias(f"{flag}_invalidos")
        )
        expressoes.append(valores_flags)

    valores_identificador_matriz = (
        F.sum(
            F.when((~F.col("identificador_matriz_filial").isin("1", "2")) | (F.col("identificador_matriz_filial").isNull()), 1).otherwise(0)
        ).alias("identificadores_invalidos")
    )
    expressoes.append(valores_identificador_matriz)

    valores_situacao_cadastral = (
        F.sum(
            F.when((~F.col("situacao_cadastral").isin("01", "02", "03", "04", "08")) | (F.col("situacao_cadastral").isNull()), 1).otherwise(0)
        ).alias("situacoes_cadastrais_invalidas")
    )
    expressoes.append(valores_situacao_cadastral)

    valores_permitidos = df.agg(*expressoes).first()

    assert valores_permitidos["flag_matriz_invalidos"] == 0, f"Encontrados {valores_permitidos['flag_matriz_invalidos']} registros com flag_matriz nula ou fora do domínio permitido (0, 1)"

    assert valores_permitidos["flag_ativo_invalidos"] == 0,f"Encontrados {valores_permitidos['flag_ativo_invalidos']} registros com flag_ativo nula ou fora do domínio permitido (0, 1)"

    assert valores_permitidos["identificadores_invalidos"] == 0, f"Encontrados {valores_permitidos['identificadores_invalidos']} registros com identificador_matriz_filial nulo ou fora do domínio permitido ('1', '2')"

    assert valores_permitidos["situacoes_cadastrais_invalidas"] == 0, f"Encontrados {valores_permitidos['situacoes_cadastrais_invalidas']} registros com situacao_cadastral ausente ou fora do domínio permitido ('01', '02', '03', '04', '08')"

    logger.info("Validações de valores permitidos na fato_estabelecimentos concluídas com sucesso")

def validar_consistencia(df: DataFrame) -> None:

    logger.info("Validando consistencia na tabela fato_estabelecimentos")

    consistencia_flag_matriz = (
        F.sum(
            F.when(
                (
                    (F.col("flag_matriz") == 0) &
                    (F.col("identificador_matriz_filial") == "1")
                ) | (
                    (F.col("flag_matriz") == 1) &
                    (F.col("identificador_matriz_filial") == "2")
                ), 1
            ).otherwise(0)
        ).alias("flag_matriz_inconsistentes")
    )

    consistencia_flag_ativo = (
        F.sum(
            F.when(
                (
                    (F.col("situacao_cadastral") == "02") &
                    (F.col("flag_ativo") == 0)
                ) | (
                    (F.col("situacao_cadastral") != "02") |
                    (F.col("situacao_cadastral").isNull())
                ) & 
                (F.col("flag_ativo") == 1), 1
            ).otherwise(0)
        ).alias("flag_ativo_inconsistentes")
    )
    
    consistencia_qtd_estabelecimentos = (
        F.sum(
            F.when(
                ((F.col("qtd_estabelecimentos") != 1 ) | ((F.col("qtd_estabelecimentos")).isNull())), 1
            ).otherwise(0)
        ).alias("qtd_estabelecimentos_inconsistentes")
    )

    consistencia = df.agg(
        consistencia_flag_matriz,
        consistencia_flag_ativo,
        consistencia_qtd_estabelecimentos
    ).first()

    assert consistencia['flag_matriz_inconsistentes'] == 0, f"Encontrados {consistencia['flag_matriz_inconsistentes']} registros com flag_matriz incompatível com o identificador_matriz_filial!"

    assert consistencia['flag_ativo_inconsistentes'] == 0, f"Encontrados {consistencia['flag_ativo_inconsistentes']} registros com flag_ativo incompatível com a situacao_cadastral!"
    
    assert consistencia['qtd_estabelecimentos_inconsistentes'] == 0, f"Encontrados {consistencia['qtd_estabelecimentos_inconsistentes']} registros com qtd_estabelecimentos nula ou diferente de 1!"

    logger.info("Validações de consistência das regras de negócio da fato_estabelecimentos concluídas com sucesso")

def validar_integridade_referencial(
    df_fato_estabelecimentos: DataFrame,
    df_dim_empresas: DataFrame,
    df_dim_cnaes: DataFrame,
    df_dim_localizacao: DataFrame
) -> None:
    
    logger.info("Validando integridade referencial da tabela fato_estabelecimentos")

    quantidade_estabelecimentos_sem_empresa = df_fato_estabelecimentos.join(
        df_dim_empresas,
        on= "cnpj_basico",
        how= "left_anti"
    ).count()
    
    quantidade_estabelecimentos_sem_cnae = df_fato_estabelecimentos.join(
        df_dim_cnaes,
        on= df_fato_estabelecimentos["cnae_fiscal_principal"] == df_dim_cnaes["codigo_cnae"],
        how= "left_anti"
    ).count()

    quantidade_estabelecimentos_sem_localizacao = df_fato_estabelecimentos.join(
        df_dim_localizacao,
        on= df_fato_estabelecimentos["municipio"] == df_dim_localizacao["codigo_municipio"],
        how= "left_anti"
    ).count()

    assert quantidade_estabelecimentos_sem_empresa == 0, f"Encontrados {quantidade_estabelecimentos_sem_empresa} estabelecimentos sem correspondência na dim_empresas!"

    assert quantidade_estabelecimentos_sem_cnae == 0, f"Encontrados {quantidade_estabelecimentos_sem_cnae} estabelecimentos com CNAE principal sem correspondência na dim_cnaes!"

    assert quantidade_estabelecimentos_sem_localizacao == 0, f"Encontrados {quantidade_estabelecimentos_sem_localizacao} estabelecimentos com município sem correspondência na dim_localizacao!"

    logger.info("Validações de integridade referencial da fato_estabelecimentos concluídas com sucesso")

def main():

    logger.info("Validando dados da tabela fato_estabelecimentos")

    df_fato_estabelecimentos = spark.read.table("workspace.businessradar.fato_estabelecimentos")
    df_dim_empresas = spark.read.table("workspace.businessradar.dim_empresas")
    df_dim_cnaes = spark.read.table("workspace.businessradar.dim_cnaes")
    df_dim_localizacao = spark.read.table("workspace.businessradar.dim_localizacao")

    validar_unicidade(df_fato_estabelecimentos)
    validar_valores_permitidos(df_fato_estabelecimentos)
    validar_consistencia(df_fato_estabelecimentos)
    validar_integridade_referencial(
        df_fato_estabelecimentos,
        df_dim_empresas,
        df_dim_cnaes,
        df_dim_localizacao
    )

    logger.info("Validações da tabela fato_estabelecimentos concluidas!")

if __name__ == "__main__":
    main()

