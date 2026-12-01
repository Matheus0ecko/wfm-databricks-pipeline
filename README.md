# WFM: pipeline de dados de call center em Databricks (PySpark + Asset Bundles + CI)

Pipeline **bronze → silver → gold** sobre **444 mil ligações reais** de um call center bancário ao longo de um ano inteiro. Ele gera a tabela de **demanda e desempenho por intervalo de 30 min**, que alimenta os projetos de [forecast](https://github.com/Matheus0ecko/wfm-forecast-erlang-c), [simulação](https://github.com/Matheus0ecko/wfm-simulacao-filas) e [monitor intraday](https://github.com/Matheus0ecko/wfm-monitor-intraday-slack).

## Dados

*Anonymous Bank call center* (Israel, 1999), publicado pelo [Technion SEE Lab](https://seelab.net.technion.ac.il/data/) e espelhado pela [Universidade de Berna](https://www.math-stat.unibe.ch/studium/skripten_und_lehrmaterial/datensaetze_imsv/callcenter/index_ger.html). Cada ligação percorre **URA → fila → atendimento ou abandono**, com horários de cada etapa e o agente que atendeu. A base é de uso acadêmico livre, com citação da fonte.

## Camadas

| Camada | Tabela | Linhas | O que faz |
|---|---|---|---|
| Bronze | `wfm.chamadas_bronze` | 444.448 | TSV bruto lido com esquema explícito |
| Silver | `wfm.chamadas_silver` | 417.149 | só ligações oferecidas aos agentes (atendidas ou abandonadas na fila); chegada, espera, desfecho, TMA, agente |
| Gold | `wfm.demanda_intervalo_gold` | 9.923 | por intervalo: oferecidas, atendidas, abandonos, **SLA 80/20**, TMA, ASA, agentes ativos |

**Conciliação:** a silver bate exatamente com o bruto, com 353.143 atendidas e 64.006 abandonos na fila. As 23.700 ligações encerradas ainda na URA e os 3.599 registros PHANTOM ficam de fora de propósito.

### Pegadinhas dos dados reais, tratadas no código

- O arquivo tem **19 campos por linha e 18 no cabeçalho**, por causa de um número de linha extra. Sem um esquema explícito, o Spark lê errado.
- `0:00:00` significa "não passou por esta etapa". Na ligação atendida sem fila, a chegada é o `vru_exit`.
- `call_id` se repete entre linhas de URA. A chave única é `vru_line + call_id`.

### Qualidade

O job **falha de propósito** se houver espera negativa, atendimento sem agente ou silver vazia. Assim, o forecast nunca roda sobre dados quebrados.

## Estrutura

```
databricks.yml              # bundle: job (agenda de 30 min pausada), alvos dev e prod
src/transforms.py           # regras de negócio (funções puras, testáveis)
src/pipeline.py             # job no Databricks: grava as tabelas Delta
src/job_entry.py            # notebook de entrada do job (lê os parâmetros e chama pipeline.py)
run_local.py                # mesmo pipeline com Spark local, exporta CSV
scripts/baixar_dados.py     # baixa e descompacta os 12 meses
tests/test_transforms.py    # testes com linhas no formato real do arquivo
.github/workflows/ci.yml    # testes a cada PR; deploy em prod ao entrar na main
```

## Rodar localmente

Precisa de Java 17 e Python 3.11.

```bash
pip install -r requirements-dev.txt
python scripts/baixar_dados.py dados/raw
python run_local.py dados/raw dados/gold     # gera demanda_intervalo.csv e chamadas_pico.csv
pytest -q
```

## Deploy no Databricks

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run wfm_pipeline -t dev
```

Antes de rodar, suba os `.txt` para o Volume `/Volumes/workspace/raw/contatos/`.

No GitHub, configure:
- os secrets `DATABRICKS_HOST` e `DATABRICKS_TOKEN`;
- a variável `DATABRICKS_DEPLOY=true`.

A partir daí, cada merge na `main` roda os testes e publica em `prod`.

**Rodando de verdade** na Databricks Free Edition (serverless), com resultado idêntico ao do Spark local:

| Tabela (`workspace.wfm_dev`) | Linhas |
|---|---|
| `chamadas_bronze` | 444.448 |
| `chamadas_silver` | 417.149 |
| `demanda_intervalo_gold` | 9.923 (417.149 oferecidas, 64.006 abandonos) |

**Lições de implantação:**
- Na Free Edition, o ambiente serverless `client: "1"` não é aceito; a chave atual é `environment_version`.
- `spark_python_task` não conseguiu ler os arquivos do Workspace, mas `notebook_task` consegue. Por isso o job entra por um notebook de 10 linhas e toda a lógica continua em `.py` testável.
- Logo após o deploy, a leitura de arquivos recém-enviados falhou de forma intermitente (`Errno 5`); rodar o job alguns minutos depois resolveu.
