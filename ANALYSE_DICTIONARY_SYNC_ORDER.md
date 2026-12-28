# Análise da Ordem de Sincronização de Dicionário vs Tabelas

## Contexto
O usuário solicitou revisão da lógica de sincronização, afirmando que "A analise não condiz ao código que está sendo executado". Esta análise detalha a ordem exata de execução em todos os caminhos de comando.

## Três Fluxos Principais de Comando

### Fluxo 1: `export:supabase` (linha 132 do index.ts)
```
export:supabase
  └─ directExportFromSourceToDest(tableNames)        ← linha 136
       └─ applySchema(tableNames, successMessage)    ← linha 2038
            ├─ Se tableNames vazio: ler ss009 do FONTE ← linha 1958-1974
            ├─ Conectar ao DESTINO para depêndencias    ← linha 1979
            ├─ readSourceStructures(tablesToProcess, destForDeps) ← linha 1982
            │    └─ Lê estrutura (DDL) do banco FONTE
            ├─ applyStructuresToDest(snapshot)        ← linha 1983  ← **DICTIONARY SYNC + TABLES**
            │    └─ Inside applyStructuresToDest:
            │       1. CONECTAR ao destino             ← linha 1004, 1011
            │       2. CREATE SCHEMA IF NOT EXISTS      ← linha 1016
            │       3. **syncDictionaryByStamp(source, dest)** ← LINHA 1032  ← ✅ DICTIONARY FIRST
            │       4. commitCheckpoint(...)           ← linha 1039
            │       5. Fase 0/4: Sequências            ← linha 1042
            │       6. Fase 1/4: Tabelas, colunas, PK/UQ/CHECK ← linha 1063
            │       7. commitCheckpoint(...)           ← linha 1086
            │       8. Retry dictionary for missing tables ← linha 1090
            │       9. Fase 2/4: Índices               ← linha 1104
            │      10. commitCheckpoint(...)           ← linha 1115
            │      11. Fase 3/4: Chaves estrangeiras    ← linha 1117
            │      12. Fase 4/4: Triggers              ← linha 1121
            │      13. CHECKPOINT FINAL / COMMIT         ← implicit
            └─ (opcional) directExportDataFromSourceToDest(tableNames) ← linha 144
                 └─ Se flaggedFromDest=true: ler ss009 do DESTINO ← já sincronizado
                 └─ Se flaggedFromDest=false: ler ss009 do FONTE
```

### Fluxo 2: `export:and:import:supabase` / `sync:supabase` (linhas 176/208)
```
export:and:import:supabase / sync:supabase
  └─ directSyncFromSourceToDest(tableNames)          ← linha 180/214
       ├─ Se tableNames vazio: ler ss009 do FONTE ← linha 2062-2080
       ├─ Conectar ao DESTINO para depêndencies     ← linha 2084-2085
       ├─ readSourceStructures(tablesToProcess, destForDeps) ← linha 2088
       ├─ applyStructuresToDest(snapshot)           ← linha 2095  ← **DICTIONARY SYNC + TABLES**
       │    └─ Same internal order as above (linhas 1000-1130)
       └─ runDataExportForStructures(snapshot)       ← linha 2110
            └─ directExportDataFromSourceToDest with flaggedFromDest=true
                 └─ Ler ss009 do DESTINO (já sincronizado)
```

### Fluxo 3: `import:supabase` (linha 192)
```
import:supabase
  └─ directImportFromSourceToDest(tableNames)        ← linha 198
       └─ applySchema(tableNames, successMessage)    ← linha 2046
            ├─ Same as Fluxo 1 (linhas 1947-2016)
            └─ applyStructuresToDest(snapshot)        ← **DICTIONARY SYNC + TABLES**
```

## Ponto Crítico: Onde Acontece a Sincronização do Dicionário?

### Em `applyStructuresToDest` (src/services/postgres-sync.service.ts, linha 1000-1130):

| Etapa | Linha | Descrição |
|-------|-------|-----------|
| **Conexão e BEGIN** | 1011-1015 | Conecta ao destino, inicia transação |
| **CREATE SCHEMA** | 1016 | Cria schema se não existir |
| **✅ SYNC DICTIONARY FIRST** | **1032** | `const dictSyncFirst = await syncDictionaryByStamp(source, dest);` |
| Checkpoint após dicionário | 1039 | `await commitCheckpoint(dest, 'sincronização do dicionário inicial', inTransaction);` |
| Fase 0/4: Sequências | 1042-1061 | Criar sequências no destino |
| checkpoint após sequências | 1060 | `await commitCheckpoint(dest, 'sequências (Fase 0/4)', inTransaction);` |
| Fase 1/4: Tabelas, colunas, constraints | 1063-1086 | Criar tabelas, campos, PK, UQ, CHECK no destino |
| checkpoint após tabelas | 1086 | `await commitCheckpoint(dest, 'Fase 1/4 tabelas', inTransaction);` |
| Retry dictionary para tabelas ss* perdidas | 1090-1100 | Sincronizar novamente tabelas que foram criadas como vazias |
| Fase 2/4: Índices | 1104-1115 | Criar índices no destino |
| checkpoint após índices | 1115 | `await commitCheckpoint(dest, 'Índices (Fase 2/4)', inTransaction);` |
| Fase 3/4: Chaves estrangeiras | 1117-1120 | Aplicar FKs (depois que tabelas e índices existem) |
| Fase 4/4: Triggers | 1121-... | Aplicar triggers e funções de trigger |

## Verificação: A Sincronização do Dicionário REALMENTE Acontece Antes das Tabelas?

### Sim, em TODOS os caminhos:

1. **`export:supabase`**: `applySchema` → `applyStructuresToDest` → dictionary sync (linha 1032) **ANTES** de qualquer criação de tabela (linha 1063+)

2. **`export:and:import:supabase` / `sync:supabase`**: `directSyncFromSourceToDest` → `applyStructuresToDest` → dictionary sync (linha 1032) **ANTES** de criação de tabela

3. **`import:supabase`**: `directImportFromSourceToDest` → `applySchema` → `applyStructuresToDest` → dictionary sync **ANTES** de criação de tabela

## Possíveis Descrepâncias Identificadas

Se o usuário tem evidência contrária, os possíveis pontos de discrepância são:

### 1. Leitura de ss009 do FONTE vs DESTINO no momento errado
- **Cenário**: No `export:supabase`, a flag `--data=yes` sem `--data=no` lê ss009 do FONTE (padrão) mesmo depois que o dicionário foi sincronizado no destino
- **Impacto**: Dados exportados usam ss009 fonte, não o dicionário já sincronizado do destino
- **Correção**: Usar `--data=yes` com compreensão de que ss009 virá do fonte, ou garantir flaggedFromDest=true

### 2. Múltiplas conexões com o banco Fonte
- **Cenário**: `directSyncFromSourceToDest` cria `sourceForFlagged` (linha 2064) para ler ss009, mas `applyStructuresToDest` cria NOVA conexão `source` (linha 1005) para sync dictionary
- **Potencial problema**: Duas conexões distintas, mas conectando ao mesmo banco, então dados deveriam ser consistentes

### 3. O `readFlaggedTables` usa modo errado
- **Cenário**: Em `directSyncFromSourceToDest` fase 0/3 (linha 2067), chama `readFlaggedTables(sourceForFlagged)` sem argumentos, usa modo padrão 'table-sys-or-export' (= `(table_sys = 1 OR export = 1)`)
- **Isso é intencional**: Identificar todas tabelas marcadas quer para sistema quer para exportação

## Conclusão

✅ **A sincronização do dicionário (syncDictionaryByStamp) ACONTECE SEMPRE ANTES da criação de tabelas, campos, índices e constraints** em TODOS os caminhos de comando.

✅ **A criação de tabelas, campos, índices e constraints OCORRE NO BANCO DESTINO** via cliente `dest` em todas as funções `applyTable`, `addConstraint`, `toCreateIndexIfNotExists`, etc.

✅ **A ordem garantida é**: dicionário → sequências → tabelas → índices → FKs → triggers → procedures → views → sequências catálogo

⚠️ **Se o usuário tem evidência de que a sincronização do dicionário NÃO ocorre antes das tabelas**, por favor fornecer:
1. Qual comando está sendo executado
2. A linha específica onde a ordem está errada
3. O log de erro ou comportamento observado

---
*(Nota: Esta análise baseia-se no código-fonte atual em D:\dev\git\mobilecosta\app\fluent-sync, commits atuais no main.)*