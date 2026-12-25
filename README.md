# 🔎 BusinessRadar

### Engenharia de dados aplicada ao cenário empresarial brasileiro

O **BusinessRadar** integra dados públicos do CNPJ e estimativas de população do IBGE para analisar a distribuição dos estabelecimentos no Brasil. Os indicadores permitem comparar municípios pelo número de estabelecimentos ativos a cada 10 mil habitantes e pela proporção de ativos entre os cadastrados.

Na carga da **V1.0**, dos **73.809.379 estabelecimentos** processados, **28.380.653 estavam ativos** (38,45%). A agregação por localização preservou os totais de estabelecimentos, ativos e matrizes.

O processamento em lote segue a arquitetura **Medallion (Bronze → Silver → Gold)**. A ingestão dos arquivos estáticos ocorre sob demanda. O Databricks Jobs orquestra os testes, as transformações e as validações em **18 tarefas**.

## 🛠️ Tecnologias

| Tecnologia | Uso no projeto |
| --- | --- |
| Python e PySpark | Leitura dos CSVs, transformações distribuídas, junções e agregações |
| Delta Lake e Unity Catalog | Persistência das tabelas Delta e organização dos dados no esquema `workspace.businessradar` |
| Databricks Jobs | Orquestração das tarefas e controle das dependências |
| pytest | Testes unitários das transformações que geram os indicadores |
| SQL | Reconciliação entre a tabela fato e os indicadores municipais |
| Git e GitHub | Versionamento do código e da documentação |

## 🏗️ Arquitetura

![Arquitetura do BusinessRadar, das seis fontes CSV às tabelas Delta e aos indicadores municipais](docs/arquitetura_businessradar.png)

### 🥉 Bronze — Ingestão

Seis notebooks leem os arquivos do volume `raw_data` e gravam uma tabela Delta por fonte. A coluna `arquivo_origem` identifica o arquivo de onde veio cada registro.

| Fonte | Dados utilizados | Subpastas do volume |
| --- | --- | --- |
| Dados abertos do CNPJ da Receita Federal | Empresas, estabelecimentos, CNAEs e opção pelo Simples Nacional e MEI | `empresas/`, `estabelecimentos /`, `cnaes/`, `simples/` |
| Tabela de municípios da Receita Federal (TOM) | Correspondência entre os códigos municipais da Receita e do IBGE | `municipios/` |
| IBGE | Estimativa de população por município | `populacao_ibge/` |

Os notebooks definem o esquema e a codificação por fonte. Os dados da Receita usam `ISO-8859-1` e o arquivo de população usa `UTF-8`. Na leitura dos estabelecimentos, as opções `escape` e `multiLine` tratam as aspas e as quebras de linha dentro de um registro.

### 🥈 Silver — Padronização e qualidade

- Conversão das datas, do capital social para `decimal(18,2)` e da população para inteiro de 64 bits.
- Limpeza de textos e tratamento de campos vazios ou com barras invertidas no fim.
- Deduplicação das empresas por `cnpj_basico` com `row_number()`. A janela prioriza registros com razão social e porte preenchidos e natureza jurídica diferente de `0000`.
- Construção do CNPJ completo e do código IBGE, preservando os zeros à esquerda.

#### Duas bases com 5.571 linhas e coberturas diferentes

A tabela TOM e a base de população tinham **5.571 registros cada**. A comparação dos códigos revelou duas diferenças que a contagem de linhas deixava passar.

| Localização | O que aconteceu | Como foi tratado |
| --- | --- | --- |
| Boa Esperança do Norte (MT) | Constava na base de população, mas faltava na versão da TOM utilizada | A Silver incluiu o código da Receita `1182` associado ao IBGE `5101837` e registrou a origem como `complemento_manual_validado` |
| Exterior | A TOM usava `9707` para a localização e `0` para o código IBGE | A Silver manteve `9707` e converteu o código IBGE para nulo. A Gold preservou os estabelecimentos e deixou a população e as densidades nulas |

O resultado reúne **5.572 códigos de localização**, incluindo o Exterior. Ao atualizar a TOM, é preciso verificar se Boa Esperança do Norte já consta na fonte para evitar duplicidade no [complemento manual](src/silver/silver_municipios.py).

### 🥇 Gold — Modelo analítico

Uma empresa pode ter vários estabelecimentos. O CNPJ básico identifica a empresa, enquanto o CNPJ completo permite contar a matriz e cada filial separadamente.

| Tabela | Granularidade | Conteúdo principal |
| --- | --- | --- |
| [`fato_estabelecimentos`](src/gold/fato_estabelecimentos.py) | Um CNPJ completo | Localização, CNAE principal, datas, situação cadastral e identificação de matriz ou filial |
| [`dim_empresas`](src/gold/dim_empresas.py) | Um CNPJ básico | Dados cadastrais, capital social, porte e informações do Simples Nacional e MEI |
| [`dim_cnaes`](src/gold/dim_cnaes.py) | Um código CNAE | Código e descrição da atividade econômica |
| [`dim_localizacao`](src/gold/dim_localizacao.py) | Um código de localização da Receita | Município, UF e código IBGE, quando aplicável |
| [`indicadores_empresariais_municipais`](src/gold/indicadores_empresariais_municipais.py) | Um código de localização da Receita | População, totais de estabelecimentos, ativos, matrizes e indicadores calculados |

#### Relacionamentos da tabela fato

- `cnpj_basico` → `dim_empresas.cnpj_basico`
- `cnae_fiscal_principal` → `dim_cnaes.codigo_cnae`
- `municipio` → `dim_localizacao.codigo_municipio`

#### Indicadores por município

A rotina agrupa os estabelecimentos por `municipio` antes de juntar os totais à dimensão de localização. Assim, a população aparece uma única vez por localização. Dois `LEFT JOIN` associam a população de `silver_populacao` pelo código IBGE e os totais da fato pelo código da Receita.

Um dos testes unitários simula um município com 50 mil habitantes, 100 estabelecimentos e 80 ativos.

| Indicador | Cálculo no exemplo | Resultado |
| --- | --- | ---: |
| Estabelecimentos por 10 mil habitantes | 100 ÷ 50.000 × 10.000 | 20 |
| Ativos por 10 mil habitantes | 80 ÷ 50.000 × 10.000 | 16 |
| Percentual de estabelecimentos ativos | 80 ÷ 100 × 100 | 80% |

Cada indicador fica nulo quando o denominador está ausente ou é menor ou igual a zero. Os resultados são arredondados para duas casas decimais.

## ⚙️ Orquestração

![Dependências das 18 tarefas do Job businessradar-orchestration, dos testes unitários à validação dos indicadores](docs/orquestracao_businessradar.png)

Como os arquivos desta versão são estáticos, a Bronze é carregada na primeira execução ou quando uma fonte muda. Essa escolha permite reprocessar as transformações sem reler todos os CSVs.

O Job `businessradar-orchestration` executa as 18 tarefas conforme as dependências do diagrama.

1. Executa os testes unitários e verifica se as seis tabelas Bronze existem e contêm registros.
2. Libera as seis rotinas Silver em paralelo. A construção de cada dimensão e da fato começa assim que as respectivas entradas ficam prontas.
3. Aguarda a criação da fato e a validação das três dimensões para verificar os estabelecimentos e suas referências.
4. Com a fato validada e a população tratada, calcula os indicadores municipais e valida a tabela final.

## 🧪 Testes e qualidade dos dados

Uma única tarefa do Job executa os **18 cenários de teste com pytest**. Os [testes unitários](tests/unit/test_indicadores_empresariais_municipais.py) usam dados simulados para verificar o enriquecimento da localização (2), a agregação dos estabelecimentos (4), a integração por município (6) e o cálculo dos indicadores (6).

As [validações de qualidade](tests/data_quality/) examinam as tabelas gravadas. Elas verificam a unicidade das chaves, os valores permitidos, a integridade referencial e a consistência dos indicadores.

Por exemplo, se uma localização ficar sem correspondência na agregação de estabelecimentos, o `LEFT JOIN` preserva a linha com quantidades nulas. O teste unitário confirma esse comportamento e a validação da Gold sinaliza os valores ausentes.

## 📊 Escala e reconciliação da Gold

Após a execução do Job, o notebook SQL `reconciliacao_gold`, em [`docs/`](docs/), permite comparar manualmente os totais da fato com a soma das linhas da tabela municipal.

| Métrica | Cálculo na fato | Fato | Indicadores municipais | Diferença |
| --- | --- | ---: | ---: | ---: |
| Estabelecimentos | `COUNT(*)` | 73.809.379 | 73.809.379 | **0** |
| Estabelecimentos ativos | `SUM(flag_ativo)` | 28.380.653 | 28.380.653 | **0** |
| Matrizes | `SUM(flag_matriz)` | 70.517.438 | 70.517.438 | **0** |

A regra de atividade usa `situacao_cadastral = '02'`. A identificação de matriz usa `identificador_matriz_filial = '1'`. Uma matriz ativa entra nas duas somas.

<details>
<summary>Outras contagens registradas durante o desenvolvimento</summary>

| Conjunto | Registros |
| --- | ---: |
| Dimensão de empresas | 70.517.437 |
| Base do Simples Nacional e MEI | 50.806.102 |
| Dimensão de CNAEs | 1.359 |
| Dimensão de localização | 5.572 |

Esses volumes refletem as cargas de desenvolvimento. A dimensão de empresas conta CNPJs básicos. A reconciliação de matrizes soma estabelecimentos identificados como matriz na fato.

</details>

## 📁 Estrutura do repositório

| Diretório | Conteúdo |
| --- | --- |
| [`src/bronze/`](src/bronze/) | Notebooks de ingestão sob demanda |
| [`src/silver/`](src/silver/) | Rotinas de padronização, conversão e deduplicação |
| [`src/gold/`](src/gold/) | Dimensões, fato e indicadores municipais |
| [`tests/unit/`](tests/unit/) | Testes unitários e configuração da sessão Spark para os testes |
| [`tests/data_quality/`](tests/data_quality/) | Validações sobre as tabelas do pipeline |
| [`docs/`](docs/) | Diagramas do projeto e notebook de reconciliação |

## ▶️ Como reproduzir

Os dados brutos e as tabelas Delta ficam no Databricks, fora do GitHub. A reprodução depende dos arquivos de origem e da configuração do Job no workspace.

> **Antes de executar**, confira o destino das gravações. As rotinas usam `overwrite` para substituir o conteúdo das tabelas a cada carga.

1. Importe o repositório em um workspace Databricks com acesso ao Unity Catalog, PySpark, Delta Lake e pytest.
2. Configure o esquema `workspace.businessradar` e o volume `raw_data`, ou adapte as referências nos scripts.
3. Disponibilize os CSVs em `/Volumes/workspace/businessradar/raw_data/` nas subpastas indicadas na seção Bronze. No notebook `bronze_estabelecimentos`, o caminho `estabelecimentos /` inclui um espaço antes da barra. Ajuste a leitura se a pasta do volume se chamar `estabelecimentos/`.
4. Execute os seis notebooks de `src/bronze/` na primeira carga. Quando uma fonte mudar, atualize a tabela Bronze correspondente.
5. Configure o Job no Databricks Jobs conforme o [diagrama de orquestração](docs/orquestracao_businessradar.png). Execute o fluxo e confira a validação final dos indicadores.
6. Abra o notebook `reconciliacao_gold` e compare as três métricas para a mesma carga. Os totais podem mudar com a atualização das fontes.

---

A **V1.0** entrega tabelas Delta e indicadores consultáveis em SQL. Dashboards e CI/CD ficam fora do escopo desta versão.
