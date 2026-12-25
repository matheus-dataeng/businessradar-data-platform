
import pytest 
from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.gold.indicadores_empresariais_municipais import calcular_indicadores, agregar_estabelecimentos, integrar_indicadores, enriquecer_localizacao

@pytest.fixture(scope="module")
def schema_calcular_indicadores() -> StructType:

    schema = StructType([
        StructField("populacao_estimada", LongType(), True),
        StructField("qtd_total_estabelecimentos", LongType(), True),
        StructField("qtd_estabelecimentos_ativos", LongType(), True)
    ])

    return schema

@pytest.mark.parametrize(
    "dados_entrada, resultado_esperado",
    [
        ((50000, 100, 80), (20.0, 16.0, 80.0)),
       	((20000, 50, 0), (25.0, 0.0, 0.0)),
        ((10000, 0, 0), (0.0, 0.0, None)),
        ((None, 100, 80), (None, None, 80.0)),
        ((0, 100, 80),	(None, None, 80.0)),
        ((30000, 7, 2), (2.33, 0.67, 28.57))
    ],

    ids=[     
        "dados_validos",
        "sem_estabelecimentos_ativos",
        "sem_estabelecimentos",
        "populacao_nula",
        "populacao_zero",
        "arredondamento_dos_indicadores"
    ]
)

def test_calcular_indicadores_parametrizado(spark, schema_calcular_indicadores, dados_entrada, resultado_esperado):

    dados = [dados_entrada]
    schema = schema_calcular_indicadores

    df_entrada = spark.createDataFrame(dados, schema=schema)
    df_test = calcular_indicadores(df_entrada)
    resultado = df_test.first()
    
    assert resultado["estabelecimentos_por_10mil_habitantes"] == pytest.approx(resultado_esperado[0])
    assert resultado["ativos_por_10mil_habitantes"] == pytest.approx(resultado_esperado[1])
    assert resultado["percentual_estabelecimentos_ativos"] == pytest.approx(resultado_esperado[2])


@pytest.fixture(scope="module")
def schema_agregar_estabelecimentos() -> StructType:

    schema = StructType([
        StructField("municipio", StringType(), True),
        StructField("qtd_estabelecimentos", LongType(), True),
        StructField("flag_ativo", LongType(), True),
        StructField("flag_matriz", LongType(), True)
    ])

    return schema

@pytest.mark.parametrize(
    "dados_entrada, resultado_esperado",
    [
        (
            [ 
                ("0002", 1, 0, 1),
                ("0001", 1, 1, 1),
                ("0001", 1, 1, 0),
                ("0002", 1, 0, 0),
                ("0001", 1, 0, 0)
            ],

            [ 
                ("0001", 3, 2, 1),
                ("0002", 2, 0, 1)
            ]

        ),

        (
            [ 
                ("0003", 1, 1, 1),
                ("0003", 1, 0, 1),
                ("0003", 1, 0, 0)
            ],

            [ 
                ("0003", 3, 1, 2)
            ]
        ),

        ([], []),

        (
            [
                ("0004", 1, 0, 0),
            ],

            [
                ("0004", 1, 0, 0)
            ]
        )
    ],

    ids=[
        "agregacao_de_dois_municipios",
        "municipio_com_multiplas_matrizes",
        "dataframe_vazio",
        "municipio_com_um_estabelecimento"
    ]
)

def test_agregar_estabelecimentos_por_municipio(spark, schema_agregar_estabelecimentos, dados_entrada, resultado_esperado):

    dados = dados_entrada
    schema = schema_agregar_estabelecimentos

    df_entrada = spark.createDataFrame(dados, schema=schema)
    df_test = agregar_estabelecimentos(df_entrada)
    resultado = df_test.orderBy("municipio").collect()

    assert len(resultado) == len(resultado_esperado), f"Quantidade de registros diferentes: obtido {len(resultado)}, esperado {len(resultado_esperado)}"

    for obtido, esperado in zip(resultado, resultado_esperado):
        assert obtido.municipio == esperado[0]
        assert obtido.qtd_total_estabelecimentos == esperado[1]
        assert obtido.qtd_estabelecimentos_ativos == esperado[2]
        assert obtido.qtd_matrizes == esperado[3]

@pytest.fixture(scope="module")
def schema_localizacao_enriquecida() -> StructType:

    schema = StructType([
        StructField("codigo_municipio", StringType(), True),
        StructField("codigo_ibge", StringType(), True),
        StructField("nome_municipio", StringType(), True),
        StructField("uf", StringType(), True),
        StructField("populacao_estimada", LongType(), True)
        
    ])

    return schema 

@pytest.fixture(scope="module")
def schema_estabelecimentos_por_municipio() -> StructType:

    schema = StructType([
        StructField("municipio", StringType(), True),
        StructField("qtd_total_estabelecimentos", LongType(), True),
        StructField("qtd_estabelecimentos_ativos", LongType(), True),
        StructField("qtd_matrizes", LongType(), True)
        
    ])

    return schema 

@pytest.mark.parametrize(
    "dados_localizacao, dados_estabelecimentos, resultado_esperado",
    [
        (
            [ 
                ("0001", "1111111", "Município A", "BA", 50000),
            ],

            [ 
                ("0001", 100, 80, 60)
            ],

            [ 
                ("0001", "1111111", "Município A", "BA", 50000, 100, 80, 60)
            ]
        ),

        (
            [
                ("0002", "2222222",	"Município B", "SP", 30000),
                ("0001", "1111111", "Município A", "BA", 50000)
            ],

            [
                ("0001", 100, 80, 60)
            ],

            [
                ("0001", "1111111", "Município A", "BA", 50000, 100, 80, 60),
                ("0002", "2222222",	"Município B", "SP", 30000, None, None, None)
            ]
        ),

        (
            [
                ("0001", "1111111",	"Município A", "BA", 50000)
            ],

            [
                ("0004", 50, 30, 10),
                ("0001", 100, 80, 60)
            ],

            [
                ("0001", "1111111", "Município A", "BA", 50000, 100, 80, 60)
            ]
        ),

        (
            [
                ("0002", "2222222",	"Município B", "SP", 30000),
                ("0001", "1111111",	"Município A", "BA", 50000)
            ],

            [],

            [
                ("0001", "1111111", "Município A", "BA", 50000, None, None, None),
                ("0002", "2222222",	"Município B", "SP", 30000, None, None, None)

            ]
        ),

        (
            [],

            [
                ("0001", 100, 80, 60),
                ("0002", 50, 30, 10)
            ],

            []
        ),

        (
            [
                ("0002", "2222222", "Município B", "SP", 30000),
                ("0001", "1111111",	"Município A", "BA", 50000)
            ],

            [
                ("0001", 100, 80, 60),
                ("0002", 50, 30, 10)
            ],

            [
                ("0001", "1111111",	"Município A", "BA", 50000, 100, 80, 60),
                ("0002", "2222222", "Município B", "SP", 30000, 50, 30, 10)
            ]
        )
    ],

    ids=[
        "municipio_com_correspondencia",
        "municipio_sem_correspondencia",
        "estabelecimentos_sem_localizacao",
        "dataframe_estabelecimentos_vazio",
        "dataframe_localizacao_vazio",
        "dois_municipios_com_correspondencia"
    ]
)

def test_integrar_indicadores(
    spark,
    schema_localizacao_enriquecida,
    schema_estabelecimentos_por_municipio,
    dados_localizacao,
    dados_estabelecimentos,
    resultado_esperado
):
    
    df_localizacao_enriquecida = spark.createDataFrame(dados_localizacao, schema=schema_localizacao_enriquecida)
    df_estabelecimentos_por_municipio = spark.createDataFrame(dados_estabelecimentos, schema=schema_estabelecimentos_por_municipio)

    df_test = integrar_indicadores(df_localizacao_enriquecida, df_estabelecimentos_por_municipio)
    resultado = df_test.orderBy("codigo_municipio").collect()
    colunas_esperadas = [
        "codigo_municipio", 
        "codigo_ibge", 
        "nome_municipio",
         "uf", 
         "populacao_estimada", 
         "qtd_total_estabelecimentos", 
         "qtd_estabelecimentos_ativos", 
         "qtd_matrizes"
    ]

    assert len(resultado) == len(resultado_esperado), f"Quantidade de registros diferentes: obtido {len(resultado)}, esperado {len(resultado_esperado)}"
    assert df_test.columns == colunas_esperadas, f"Colunas divergentes. Obtido: {df_test.columns}. Esperado: {colunas_esperadas}"

    for obtido, esperado in zip(resultado, resultado_esperado):
        assert obtido.codigo_municipio == esperado[0]
        assert obtido.codigo_ibge == esperado[1]
        assert obtido.nome_municipio == esperado[2]
        assert obtido.uf == esperado[3]
        assert obtido.populacao_estimada == esperado[4]
        assert obtido.qtd_total_estabelecimentos == esperado[5]
        assert obtido.qtd_estabelecimentos_ativos == esperado[6]
        assert obtido.qtd_matrizes == esperado[7]

@pytest.fixture(scope="module")
def schema_dim_localizacao() -> StructType:

    schema = StructType([
        StructField("codigo_municipio", StringType(), True),
        StructField("codigo_ibge", StringType(), True),
        StructField("nome_municipio", StringType(), True),
        StructField("uf", StringType(), True)
    ])

    return schema 

@pytest.fixture(scope="module")
def schema_silver_populacao() -> StructType:

    schema = StructType([
        StructField("codigo_ibge", StringType(), True),
        StructField("populacao_estimada", LongType(), True)
    ])

    return schema 

@pytest.mark.parametrize(
    "dados_localizacao, dados_populacao, resultado_esperado",
    [
        (
            [
                ("0002", "2222222",	"Município B", "SP"),
                ("0003", "3333333", "Município C", "PE"),
                ("0001", "1111111", "Município A", "BA")
            ],

            [
                ("1111111",	50000),
                ("4444444",	15000),
                ("2222222",	30000)
            ],

            [
                ("0001", "1111111", "Município A", "BA", 50000),
                ("0002", "2222222",	"Município B", "SP", 30000),
                ("0003", "3333333", "Município C", "PE", None)
            ]
        ),

        (
            [
                ("0002", "2222222", "Município2", "SP"),
                ("0003", "3333333",	"Município3", "PE"),
                ("0001", "1111111",	"Município1", "BA")
            ],

            [],

            [
                ("0001", "1111111",	"Município1", "BA", None),
                ("0002", "2222222",	"Município2", "SP", None),
                ("0003", "3333333",	"Município3", "PE", None)
            ]
        )
    ],

    ids=[
        "municipios_com_e_sem_populacao",
        "dataframe_populacao_vazio"
    ]
)

def test_enriquecer_localizacao(
    spark,
    schema_localizacao_enriquecida, 
    schema_dim_localizacao,
    schema_silver_populacao,
    dados_localizacao,
    dados_populacao,
    resultado_esperado
):

    df_localizacao = spark.createDataFrame(dados_localizacao, schema=schema_dim_localizacao)
    df_populacao = spark.createDataFrame(dados_populacao, schema=schema_silver_populacao)

    df_test = enriquecer_localizacao(df_localizacao, df_populacao)
    resultado = df_test.orderBy("codigo_municipio").collect()

    assert len(resultado) == len(resultado_esperado), f"Quantidade de registros diferentes: obtido {len(resultado)}, esperado {len(resultado_esperado)}"
    assert df_test.columns == schema_localizacao_enriquecida.fieldNames()

    for obtido, esperado in zip(resultado, resultado_esperado):
        assert obtido.codigo_municipio == esperado[0]
        assert obtido.codigo_ibge == esperado[1]
        assert obtido.nome_municipio == esperado[2]
        assert obtido.uf == esperado[3]
        assert obtido.populacao_estimada == esperado[4]
        













