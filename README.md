# Fluent Database Sync

## 📋 Visão Geral

O **Fluent Database Sync** é uma ferramenta TypeScript para sincronizar a **estrutura** (DDL) entre bancos PostgreSQL — em especial Supabase — diretamente de banco para banco (DB‑to‑DB), sem arquivos intermediários. Também exporta metadados locais modelados a partir do dicionário do Fluent Delphi (tabelas `ss009`, `ss012`, `ss013`, `ss036`) para JSON.

A sincronização usa o driver [`pg`](https://node-postgres.com/) com SQL real no PostgreSQL (não usa a API REST do Supabase, que não é capaz de executar DDL).

## 🛠️ Funcionalidades

| Categoria | Funcionalidades |
|-----------|----------------|
| **Sync DB‑to‑DB** | Lê a estrutura do banco fonte e aplica no destino: tabelas, colunas, defaults, identity/serial, PK, UNIQUE, CHECK, FK, índices, triggers (com funções de trigger) e comentários |
| **Import com filtro** | Aplica apenas tabelas específicas (`t1,t2`) |
| **Idempotente e não destrutivo** | Pode ser reexecutado; cria apenas o que falta no destino, sem remover objetos existentes |
| **Configurações** | Credenciais fonte/destino salvas via Prisma (`SupabaseConfiguration`) |
| **Export local** | Exporta os metadados do Prisma (`TableDefinition`, `FieldDefinition`, `IndexDefinition`, `TriggerDefinition`, `ConstraintDefinition`) para `export/structure.json` |
| **CLI** | Comandos de sync, configuração, init, status e reset |

## 📦 Instalação

```bash
npm install
npm run prisma:generate
npm run build
```

Requisitos: Node.js 20+ e acesso de rede aos bancos PostgreSQL de origem e destino.

## ⚙️ Configuração

Copie `.env.example` para `.env` e preencha:

```env
# Banco FONTE (de onde a estrutura é lida)
SUPABASE_SOURCE_URL="postgresql://postgres:SUA_SENHA@localhost:5432/postgres"

# Banco DESTINO (onde a estrutura é aplicada)
SUPABASE_DEST_URL="postgresql://postgres:SUA_SENHA@db.xxx.supabase.co:5432/postgres"

# Banco LOCAL usado pelo Prisma (export e tabela SupabaseConfiguration)
DB_URL="postgresql://postgres:SUA_SENHA@localhost:5432/fluent_sync"

# Configuração de empresa e filial para a aplicação do dicionário
# (views, procedures e sequences com modo 1/2). Padrão: 0000 e 001.
FLUENT_COMPANY_CODE="0000"
FLUENT_BRANCH_MASKED="001"

APP_NAME="Fluent Database Sync - Supabase"
```

Observações:

- Senhas com caracteres especiais (`@`, `#`, `/`, `:`, `?`) devem ser codificadas na URL (ex.: `@` → `%40`).
- Bancos remotos (ex.: Supabase) usam TLS automaticamente; para forçar outro comportamento use `?sslmode=disable|require|verify-ca|verify-full` na URL.
- O `.env` contém credenciais sensíveis e está no `.gitignore` — **não o commite**.
- `DB_URL` é usado apenas pelo Prisma (comandos `status`, `reset`, `supabase:config:*`, `export` e `init`). O sync DB‑to‑DB usa somente `SUPABASE_SOURCE_URL` e `SUPABASE_DEST_URL`.

### Inicializando o banco local (Prisma)

```bash
npm run prisma:push        # equivale a: prisma db push (lê DB_URL)
# ou
node dist/index.js init
```

Isso cria as tabelas do Prisma, incluindo `SupabaseConfiguration`.

## 🚀 Comandos CLI

### Sincronização de estrutura (banco → banco)

| Comando | Descrição |
|---------|-----------|
| `node dist/index.js sync:supabase [t1,t2]` | Sincronização completa: lê a estrutura do fonte e aplica no destino (filtro opcional de tabelas). Exportação de dados depende da flag `--data`. |
| `node dist/index.js export:supabase [t1,t2]` | Aplica a estrutura do banco fonte no banco destino (filtro opcional de tabelas). Padrão: inclui exportação de dados (--data=yes). Use `--data=no` para somente estrutura. |
| `node dist/index.js import:supabase [t1,t2]` | Idem, com filtro opcional de tabelas (lista separada por vírgula). Exportação de dados segue a flag `--data` do comando sincronização. |
| `node dist/index.js export:and:import:supabase [t1,t2]` | Alias para a sincronização completa. Exportação de dados segue a flag `--data`. |
| `node dist/index.js drop:system:supabase` | Remove objetos de sistema do destino marcados com `ss009.table_sys=1` ou `export=1` (views, sequências, tabelas). |
| `node dist/index.js drop:database` | Remove **todos** os objetos do banco destino (tables, triggers, procedures, views) usando `DROP SCHEMA public CASCADE`. Recria o schema após a remoção. |
| `node dist/index.js check:supabase` | Valida as URLs e testa as conexões fonte/destino |

Toda a aplicação no destino roda em uma **única transação**: se algo falhar, é feito rollback e nada fica parcialmente aplicado. O código de saída é `1` em caso de erro.

**Dependências automáticas no filtro de tabelas:** ao informar `[t1,t2]`, o sync inclui automaticamente (de forma recursiva) as tabelas de que elas dependem:

- tabelas referenciadas por chaves estrangeiras (FKs);
- tabelas referenciadas pelas funções de trigger (`%TYPE`, `%ROWTYPE`, `tabela.coluna`, `FROM/INTO/JOIN/UPDATE tabela`);
- sequências referenciadas por defaults de coluna (`nextval(...)`) e por funções de trigger (`nextval/currval/setval`), criadas na Fase 0 — sequências de colunas `serial` convertidas em `IDENTITY` são criadas automaticamente pela própria coluna e não são duplicadas.

Cada inclusão automática aparece no log com o motivo (ex.: `+ ss032 — incluída por: função "ss_00007" (trigger "ss_00007" de "ss012")`). Tabelas inexistentes informadas explicitamente no filtro continuam gerando erro.

### Configuração Supabase (Prisma)

| Comando | Descrição |
|---------|-----------|
| `node dist/index.js supabase:config:setup` | Verifica a tabela de configurações e lista as configurações salvas |
| `node dist/index.js supabase:config:add <nome> <url_fonte> <url_destino>` | Adiciona uma configuração |
| `node dist/index.js supabase:config:remove <nome>` | Remove uma configuração |
| `node dist/index.js supabase:config:list` | Lista as configurações salvas (senhas mascaradas) |
| `node dist/index.js supabase:config:get <nome>` | Mostra a configuração e testa as conexões fonte/destino |

### Export local e manutenção

| Comando | Descrição |
|---------|-----------|
| `node dist/index.js export` | Exporta os metadados locais (Prisma) para `export/structure.json` |
| `node dist/index.js init` | Inicializa/atualiza o banco local executando `prisma db push` |
| `node dist/index.js status` | Mostra a quantidade de tabelas cadastradas no banco local |
| `node dist/index.js reset` | Remove e recria o schema `public` do banco local (DB_URL) — **destrutivo** |
| `node dist/index.js reset-and-init` | `reset` seguido de `init` |

### Scripts npm

| Script | Descrição |
|--------|-----------|
| `npm run dev` | Executa o CLI em modo desenvolvimento (`ts-node-dev`) |
| `npm run build` | Compila TypeScript para `dist/` |
| `npm start` | Executa `dist/index.js` |
| `npm run prisma:generate` | Gera o Prisma Client |
| `npm run prisma:push` | Aplica o schema Prisma no banco `DB_URL` (`prisma db push`) |
| `npm run prisma:migrate` | Aplica migrações (`prisma migrate deploy`) |

## 🔄 Fluxo de Trabalho

```bash
# 1. Build
npm run build

# 2. Verificar conexões
node dist/index.js check:supabase

# 3. Sincronizar estrutura (fonte -> destino)
node dist/index.js sync:supabase

# 4. Sincronizar apenas tabelas específicas
node dist/index.js import:supabase clientes,pedidos
```

## 📊 Fluxo de Execução do Sync (Visual)

O comando `sync:supabase` executa todo o processo dentro de uma unica transacao no banco destino, nas seguintes fases:

```
FLUENT DATABASE SYNC - FLUXO DE EXECUCAO

  1. LEITURA ss009 (Fonte)
         |
         v
  2. LEITURA ESTRUTURA   3. DEPENDENCIAS (Destino)
  (apenas tabelas ss009) | FKs, sequencias, triggers
                         | (apenas no destino)
         |                      |
         v                      v
  4. APLICA ESTRUTURA          |
  Fase 0: Sequencias           |
  Fase 1: Tabelas              |
  Fase 2: Indices              |
  Fase 3: FKs                  |
  Fase 4: Triggers             |
         |                      |
         v                      v
  5. DICIONARIO ss*            |
  (sync por stamp_)            |
         |                      |
         v                      v
  6. CATALOGO (Fases 5-7)      |
  5: Procedures                |
  6: Views                     |
  7: Sequences                 |
         |                      |
         v                      v
  7. EXPORTACAO DE DADOS       |
  (tabelas ss009.table_sys=1   |
   ou export=1 do DESTINO)     |
         |                      |
         v                      v
  8. COMMIT (Destino)          |
```

### Detalhes das Fases

| Fase | Nome | O que faz | Banco lido | Banco escrito |
|------|------|-----------|------------|---------------|
| 0 | Identificacao ss009 | Le ss009 do fonte para descobrir tabelas com table_sys=1 ou export=1 | Fonte | - |
| 1 | Leitura estrutura | Le colunas, constraints, indices e triggers das tabelas selecionadas | Fonte | - |
| 1 | Dependencias | Resolve FKs, sequencias e triggers no destino (estado real) | Destino | - |
| 2 | Aplica estrutura | Cria tabelas, colunas, comentarios, constraints (exceto FK), indices | - | Destino |
| 3 | Dicionario ss* | Sincroniza tabelas ss* com stamp_ (upsert por PK) | Fonte -> Destino | Destino |
| 4 | Procedures (5/7) | CREATE OR REPLACE FUNCTION de ss036 com SAVEPOINT por objeto | Fonte | Destino |
| 5 | Views (6/7) | CREATE VIEW traduzido (s_parser) de ss009, multipassadas | Fonte | Destino |
| 6 | Sequencias (7/7) | CREATE SEQUENCE de ss006 com nome fisico por modo | Fonte | Destino |
| 7 | Exportacao dados | Copia dados das tabelas sinalizadas em ss009 (via COPY) | Fonte -> Destino | Destino |
| 8 | COMMIT | Confirma toda a transacao no destino | - | Destino |

### Regras importantes

- Tudo roda em uma unica transacao no destino: se qualquer objeto falhar, e feito ROLLBACK e nada fica parcialmente aplicado.
- Cada objeto do catalogo (procedure, view, sequencia) e aplicado dentro de um SAVEPOINT proprio, isolando falhas individuais.
- A lista completa de tabelas do banco e lida apenas para comparacao/resolucao de nomes fisicos, nunca para determinar o que sera processado.
- Dependencias (FKs, sequencias, triggers) sao lidas do banco destino, pois refletem o estado real das tabelas ja sincronizadas.
- Exportacao de dados le ss009 do destino (dicionarios ja sincronizados) para saber quais tabelas fisicas copiar.

### 🗄️ O que é sincronizado

- **Tabelas** do schema `public` (tabelas comuns; partições e a tabela `_prisma_migrations` são ignoradas)
- **Colunas**: tipo, `NOT NULL`, `DEFAULT`, identity/serial (convertidos em `GENERATED ... AS IDENTITY`), colunas geradas (`STORED`) e comentários
- **Constraints**: `PRIMARY KEY`, `UNIQUE`, `CHECK` e `FOREIGN KEY` (FKs são aplicadas depois de todas as tabelas; FKs cuja tabela referenciada não existe no destino são ignoradas com aviso)
- **Índices** (excluindo os que apenas sustentam constraints)
- **Triggers** não internos e suas **funções de trigger** (`CREATE OR REPLACE FUNCTION`)
- **Sequências** referenciadas por defaults de coluna (`nextval(...)`) e funções de trigger (`nextval/currval/setval`), criadas na Fase 0 (sequências de colunas `serial` viram `IDENTITY` e são criadas pela própria coluna)
- **Funções de trigger em linguagem C** (ex.: `lo_manage`, de `$libdir/lo`): não são recriadas via `CREATE FUNCTION` (exigiria superusuário); o sync instala a extensão correspondente no destino com `CREATE EXTENSION IF NOT EXISTS <extensão> WITH SCHEMA <schema>` (ex.: `lo`). Se a extensão não estiver disponível/instalável no destino, o trigger é ignorado com aviso (`WARN`) no log

### 💾 Exportação de dados com flag `--data`

Os comandos `export:supabase`, `import:supabase` e `sync:supabase` agora suportam a flag `--data`:

- **Sem flag ou `--data=yes`** (padrão): inclui exportação de dados das tabelas marcadas com `export=1` em `ss009` no banco destino.
- **`--data=no`**: apenas sincroniza a estrutura (tabelas, colunas, constraints, índices, triggers, procedures, views, sequências), sem copiar dados.

Isso permite executar sincronizações de estrutura somente quando não é desejado copiar os dados, economizando tempo e largura de banda.

**Exemplos:**

```bash
# Padrão: estrutura + dados
node dist/index.js sync:supabase

# Somente estrutura (sem dados)
node dist/index.js sync:supabase --data=no

# Estrutura + dados
node dist/index.js export:supabase --data=yes

# Somente estrutura via export:supabase
node dist/index.js export:supabase --data=no
```

### 🗑️ Remoção de objetos de sistema do catálogo

O comando `drop:system:supabase` remove do banco de destino todas as tabelas, views e sequências cujos nomes estão sinalizados em `ss009` com `table_sys = 1` ou `export = 1` (e `status = 0` e `view = 0`).

### 💣 Remoção completa do banco (`drop:database`)

O novo comando `drop:database` remove **todos** os objetos do banco de destino:

- Executa `DROP SCHEMA public CASCADE` para remover todas as tabelas, views, procedures, functions, sequences e triggers
- Recria o schema `public` após a remoção
- **Uso**: `node dist/index.js drop:database`
- ⚠️ **Atenção**: Esta operação é destrutiva — todos os dados nas tabelas serão perdidos.

### Limitações conhecidas

- Sincroniza apenas a **estrutura**, não os dados.
- Não sincroniza tipos customizados (enums, domains), políticas RLS/grants, publicações/replicação nem objetos de outros schemas.
- Extensões são instaladas automaticamente apenas quando exigidas por funções de trigger em linguagem C; funções SQL/PL/pgSQL que dependam de outras extensões (ex.: `digest()` do `pgcrypto`) requerem a extensão já instalada no destino.
- Tabelas/colunas/constraints existentes no destino **não** são alteradas nem removidas: apenas o que falta é criado (colunas novas são adicionadas com `ALTER TABLE ... ADD COLUMN`).
- Funções de trigger são recriadas com `CREATE OR REPLACE FUNCTION` (podem sobrescrever uma função de mesmo nome no destino).
- Tabelas com colunas `NOT NULL` sem default não podem ter a coluna adicionada a uma tabela já existente com dados.

### 📤 Exportação de dados baseada em ss009 (do destino)

A exportação de dados das tabelas marcadas com `table_sys = 1` ou `export = 1` em `ss009` é feita **a partir do banco destino**, usando as tabelas de dicionário `ss*` já sincronizadas na Fase Dicionário. O fluxo é:

1. **Lê `ss009` do destino** para identificar tabelas marcadas (`table_sys = 1` ou `export = 1`, `status = 0`, `view = 0`);
2. **Resolve os nomes físicos** das tabelas no destino;
3. **Conecta ao fonte** apenas para copiar os dados das tabelas identificadas;
4. **Aplica no destino** dentro de uma transação: desabilita triggers, deleta dados existentes, copia via `COPY` streaming, ajusta sequências, reabilita triggers e valida constraints.

Isso evita ler `ss009` do banco fonte apenas para descobrir quais tabelas físicas exportar, já que as tabelas de dicionário estão disponíveis no destino após a sincronização de estrutura.

Para exportação direta (comando `export:data`), a leitura de `ss009` continua sendo feita do banco fonte.

### 🗑️ Remoção de objetos de sistema do catálogo

O comando `drop:system:supabase` remove do banco de destino todas as tabelas, views e sequências cujos nomes estão sinalizados em `ss009` com `table_sys = 1` ou `export = 1` (e `status = 0` e `view = 0`).

### 💾 Exportação de dados com flag `--data`

Os comandos `export:supabase`, `import:supabase` e `sync:supabase` agora suportam a flag `--data`:

- **Sem flag ou `--data=yes`** (padrão): inclui exportação de dados das tabelas marcadas com `export=1` em `ss009` no banco destino.
- **`--data=no`**: apenas sincroniza a estrutura (tabelas, colunas, constraints, índices, triggers, procedures, views, sequências), sem copiar dados.

Isso permite executar sincronizações de estrutura somente quando não é desejado copiar os dados, economizando tempo e largura de banda.

**Exemplos:**

```bash
# Padrão: estrutura + dados
node dist/index.js sync:supabase

# Somente estrutura (sem dados)
node dist/index.js sync:supabase --data=no

# Estrutura + dados
node dist/index.js export:supabase --data=yes

# Somente estrutura via export:supabase
node dist/index.js export:supabase --data=no
```

**Ordem de remoção (para respeitar dependências):**

1. **Views** que referenciam as tabelas a serem removidas (views comuns e materializadas);
2. **Constraints FK** que referenciam as tabelas a serem removidas (constraints na tabela filha que apontam para a tabela pai);
3. **Sequências** propriedade de colunas das tabelas a serem removidas (`pg_depend` com `deptype = 'a'`);
4. **Tabelas** sinalizadas em `ss009` (`table_sys = 1` ou `export = 1`).

Cada objeto é removido dentro de uma transação com `DROP ... IF EXISTS`, e falhas individuais são registradas como `WARN` sem abortar a operação inteira.

Exemplo de uso:

```bash
node dist/index.js drop:system:supabase
```

⚠️ Esta operação é destrutiva: todos os dados nas tabelas removidas serão perdidos.

## 🏗️ Aplicação do catálogo do dicionário Delphi (views, procedures e sequências)

Além da estrutura física (tabelas, colunas, constraints, índices e triggers), o sync aplica os objetos do catálogo do Fluent Delphi armazenados nas tabelas `ss*` do banco fonte. Essa aplicação ocorre dentro da mesma transação de destino, nas fases 5–7:

### Fase Dicionário (antes da fase 1)
O conteúdo das tabelas do dicionário (`ss*` com coluna `stamp_`, ex.: `ss001`, `ss002`, ..., `ss036`) é sincronizado da fonte para o destino por comparação de `stamp_` (upsert baseado na chave primária):
- registro ausente no destino → `INSERT` preservando o `stamp_` da fonte;
- `stamp_` da fonte maior que o do destino → `UPDATE`;
- caso contrário → mantido o registro do destino.

Tabelas sem chave primária utilizável (ex.: `ss028`, `ss1600000000`) são ignoradas com aviso (`WARN`). Tabelas que ainda não existem no destino são sincronizadas novamente após a fase 1, quando já foram criadas.

### Fase 5/7 — Procedures e funções (ss036)
Procedures e funções armazenadas em `ss036` são aplicadas com `CREATE OR REPLACE FUNCTION`, seguindo a lógica do Delphi (`uImportCatalogApi.LoadProcedures` / `ApplyProcedure`):
- O nome físico da rotina segue o `modo` de `ss036` mais `FLUENT_COMPANY_CODE` e `FLUENT_BRANCH_MASKED`:
  - `modo 0`: `rotina`
  - `modo 1`: `rotina` + `FLUENT_COMPANY_CODE` + `000`
  - `modo 2`: `rotina` + `FLUENT_COMPANY_CODE` + `FLUENT_BRANCH_MASKED`
- Validação de exclusividade: rotinas compartilhadas (`modo 1`) ou padrão (`modo 0`) que referenciem tabelas exclusivas (`ss009.modo = 2`) não são aplicadas (erro gravado em `WARN`).
- Referências `ALIAS####???` a outras rotinas são traduzidas para o nome físico da rotina referenciada, usando o `modo` de cada uma.
- Rotinas já existentes no destino são ignoradas (idempotente).

### Fase 6/7 — Views do catálogo (ss009)
Views (`ss009.view = 1`, `status = 0`) são criadas com `CREATE [MATERIALIZED] VIEW nome AS <viewsql>`, com tradução alinhada com `TSysUtils.Translate` / `s_parser` do Delphi:
- `[(ALIAS)]` → nome físico da tabela (conforme `ss009.modo`).
- `ALIAS####???` / `ALIAS####000` → nome físico da rotina referenciada (conforme `ss036.modo`).
- `???` → código da filial (apenas `modo 2`); `####` → código da empresa.
- Views compartilhadas (`modo 1`) ou padrão (`modo 0`) que referenciem tabelas exclusivas não são criadas.
- Views são aplicadas em múltiplas passadas (até 10) para resolver dependências entre views (a ordem do catálogo não é topológica).

### Fase 7/7 — Sequências do dicionário (ss006)
Sequências em `ss006` são criadas com `CREATE SEQUENCE nome INCREMENT BY <increment> START WITH <startvalue>`:
- O nome físico segue o `modo` da sequência, `FLUENT_COMPANY_CODE` e `FLUENT_BRANCH_MASKED`, com o sufixo `seq`.
- Quando há uma `rotina` associada, o valor inicial é obtido executando essa rotina na fonte (nome físico da rotina conforme `ss036.modo`); caso contrário, usa `startvalue` de `ss006`.

### Configuração de empresa e filial
Os sufixos dos nomes físicos nos modos 1 e 2 vêm de variáveis de ambiente:

| Variável | Descrição | Padrão |
|----------|-----------|--------|
| `FLUENT_COMPANY_CODE` | Código da empresa usado para compor nomes físicos no modo 1 e modo 2 | `0000` |
| `FLUENT_BRANCH_MASKED` | Máscara da filial (StrZero(Code, 3)) usada no modo 2 | `001` |

Cada objeto do catálogo é aplicado dentro de um **SAVEPOINT** próprio, de modo que a falha de um objeto individual (ex.: tipo ausente, sintaxe inválida) não aborta a transação inteira — o objeto é marcado com `WARN` e o sync prossegue.

## 🗄️ Estrutura de Dados (metadados locais)

| Tabela Delphi | Model Prisma | Descrição |
|---------------|--------------|-----------|
| **ss009** (Tabelas) | `TableDefinition` | Metadados de tabelas do dicionário |
| **ss012** (Campos) | `FieldDefinition` | Colunas/campos de cada tabela |
| **ss013** (Índices) | `IndexDefinition` | Índices criados sobre as tabelas |
| **ss036** (Triggers) | `TriggerDefinition` | Triggers e procedimentos armazenados |
| **Constraints** | `ConstraintDefinition` | Chaves PK, FK, Unique, Check |
| — | `SupabaseConfiguration` | Configurações de conexão fonte/destino |
| — | `EnvironmentConfig`, `MigrationHistory` | Configurações de ambiente e histórico de migrações |

## 🏗️ Arquitetura

```
src/
├── index.ts                              # CLI (comandos e apresentação)
└── services/
    ├── postgres-sync.service.ts          # Leitura do catálogo (pg_catalog) e aplicação de DDL via pg
    ├── initialize-database.ts            # handler() de init (prisma db push) + reexports do sync
    ├── export-structure.ts               # Export JSON dos metadados Prisma + validação Zod
    ├── supabase-config.service.ts        # CRUD de configurações (Prisma) e teste de conexões
    └── logger.ts                         # Log de processamento (console + logs/fluent-sync-AAAA-MM-DD.log)
```

Tecnologias: TypeScript (ES2022), Prisma ORM, `pg` (node-postgres), Zod, dotenv.

## 🐛 Tratamento de Erros

- Falhas de conexão, URL inválida, tabela inexistente no filtro ou erro de DDL retornam `success: false` com a mensagem em `error`.
- O CLI imprime `❌`/`📝` e define exit code `1`.
- O sync no destino é transacional (rollback em caso de erro).

## 📝 Logs de processamento

Todas as operações (sync, export, import, init, reset, status, check e configurações) registram o passo a passo do processamento no console **e** em um arquivo de log por dia:

```
logs/fluent-sync-AAAA-MM-DD.log
```

Formato de cada linha:

```
[2026-12-27 11:45:03.123] [INFO] [Fase 1/4] (1/4) Aplicando tabela "auditoria"
[2026-12-27 11:45:03.140] [SUCCESS]   → Tabela "auditoria" criada (2 coluna(s))
[2026-12-27 11:45:03.201] [ERROR] Falha ao aplicar estrutura na tabela "pedidos": ...
```

Níveis: `DEBUG`, `INFO`, `SUCCESS`, `WARN`, `ERROR`. Cada execução registra o comando, início/fim, tempo total, exit code e o caminho do arquivo de log. Senhas são sempre mascaradas (`usuario:***@host`).

O que é registrado por operação:

- **sync / export / import**: conexão com fonte e destino (URL mascarada), total de tabelas encontradas, dependências incluídas automaticamente (com o motivo), sequências necessárias, leitura tabela a tabela (colunas, constraints, índices, triggers), cada fase (sequências → tabelas → FKs → índices → triggers), instalação de extensões para funções C, criação/alteração de colunas e constraints, `BEGIN`/`COMMIT`/`ROLLBACK` e erros por tabela.
- **export local**: leitura dos metadados via Prisma, total de tabelas e gravação do JSON.
- **init / reset / reset-and-init**: comandos executados, criação/recriação do schema e saída do `prisma db push`.
- **status / check:supabase / supabase:config:\***: consultas, validações e testes de conexão (fonte e destino).

Variáveis de ambiente opcionais:

| Variável | Descrição | Padrão |
|----------|-----------|--------|
| `FLUENT_SYNC_LOG_LEVEL` | Nível mínimo exibido/gravado: `debug`, `info`, `warn`, `error` ou `silent` | `info` |
| `FLUENT_SYNC_LOG_DIR` | Diretório dos arquivos de log (relativo ao diretório atual ou absoluto) | `logs/` na raiz do projeto |

Exemplos:

```bash
# Log detalhado (inclui passos de DEBUG)
FLUENT_SYNC_LOG_LEVEL=debug node dist/index.js sync:supabase

# Somente avisos e erros no console/arquivo
FLUENT_SYNC_LOG_LEVEL=warn node dist/index.js check:supabase

# Logs em outro diretório
FLUENT_SYNC_LOG_DIR=D:/logs/fluent node dist/index.js export
```

## 🔐 Segurança

- Senhas são mascaradas em todos os logs (`postgresql://usuario:***@host:porta/banco`).
- Não commite o `.env`. Se credenciais já foram expostas (ex.: em histórico git ou prints), revogue‑as e gere novas.

## 📄 Licença

MIT.
