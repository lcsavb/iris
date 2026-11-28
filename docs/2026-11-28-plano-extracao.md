# `iris`: plano de extração e adoção de um outbox transacional

**Status:** revisado após revisão independente · **Alvo:** Rust, PostgreSQL, SQLx 0.9, Tokio

> **Nome.** Íris, mensageira dos deuses, que cruza o arco-íris entre os mundos. A crate leva mensagens de uma transação de banco até os handlers que produzem efeitos fora dela.

## 1. Contexto

Existem dois aplicativos envolvidos, descritos aqui só pelo papel:

- **App de origem:** tem um outbox transacional maduro, em produção, escrito dentro do próprio app. Usa SQLx 0.8. Todos os seus eventos já passam pelo outbox.
- **App adotante:** usa um barramento de eventos em processo, do tipo dispara-e-esquece. Usa SQLx 0.9. Sofre de dual-write: grava o estado, commita, e só então publica o evento em memória. Se o processo cai entre as duas coisas, o evento se perde.

`iris` é a extração desse outbox para uma biblioteca compartilhada: envelope, entregas por handler, relay baseado em lease, sem broker.

## 2. Decisões

| Tema | Decisão |
|---|---|
| Estratégia | **Copiar, não mover.** O app de origem mantém seu código intocado. O app adotante usa a crate primeiro e roda em produção por um tempo. O app de origem troca depois, ou nunca, num PR de refatoração pura. |
| SQLx | A série 0.x mira **só SQLx 0.9**. Todo SQL é `&'static str`, o que mantém barata uma feature `sqlx-08` futura (§6). **A crate não abstrai o SQLx, por decisão:** os apps não vão trocar de biblioteca, e uma camada por cima só custaria manutenção. |
| Tabelas | Nomes fixos num schema próprio, `outbox`: `outbox.events`, `outbox.deliveries`, `outbox.audit_log`, `outbox.replay_audit`, `outbox.processed_events`. Isola as tabelas da crate e permite permissões por schema. Não configurável em 0.x. |
| Migrations | Pertencem a cada app, inclusive o `CREATE SCHEMA outbox` e os `GRANT`. A crate não cria nem altera tabelas; traz SQL de referência e uma verificação de compatibilidade. |
| Fronteira transacional | `record(conn: &mut PgConnection, ...)`, chamado com `&mut *tx`: o envelope entra na transação de quem chama. Sem Unit of Work e sem trait por cima da transação. |
| Genérico | Tipo do evento, handlers, registro, configuração do relay. |
| Fica no app | Eventos de domínio, nomes de handler, autorização, telas, rótulos, alertas. |
| Escopo | "Bom o bastante". Sem broker, sem hooks de observabilidade, sem schema configurável. |

## 3. Modelo

### 3.1 Tabelas (resumo de `reference_sql/0001_outbox.sql`)

```sql
CREATE TABLE outbox.events (
    id UUID PRIMARY KEY, event_type TEXT NOT NULL, schema_version INTEGER NOT NULL DEFAULT 1,
    aggregate_type TEXT NOT NULL, aggregate_id UUID NOT NULL, aggregate_version BIGINT,
    correlation_id UUID, causation_id UUID, payload JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE outbox.deliveries (
    event_id UUID NOT NULL REFERENCES outbox.events(id) ON DELETE CASCADE,
    handler_name TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,                -- falhas
    lease_expiration_count INTEGER NOT NULL DEFAULT 0,  -- quedas no meio da lease
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner UUID, lease_until TIMESTAMPTZ, started_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ, failed_at TIMESTAMPTZ,
    last_error_code TEXT, last_error_summary TEXT,      -- resumo <= 512 chars
    PRIMARY KEY (event_id, handler_name),
    CHECK (processed_at IS NULL OR failed_at IS NULL)
);
-- outbox.audit_log: trilha sem payload (ids, handlers_ok, resolution, resolved_by, note)
-- outbox.replay_audit: quem reexecutou qual evento, quando e por quê
```

Regras do modelo:

- Uma linha em `outbox.events` existe **só enquanto o evento não está resolvido**. Toda resolução (todos os handlers confirmaram, descarte, resolução manual, expiração) apaga a linha e deixa o registro em `outbox.audit_log`.
- Cada handler tem sua própria linha em `outbox.deliveries`, com retry e estado independentes.
- `handler_name` é contrato persistido: `[a-z0-9_]{1,64}`. Renomear um handler é adicionar o novo e drenar o antigo.

### 3.2 Layout da crate (v0.1)

```
iris/
  reference_sql/0001_outbox.sql   # CREATE SCHEMA IF NOT EXISTS outbox; 5 tabelas; modelo de GRANT comentado
  src/event.rs        # OutboxEvent, Envelope<E>
  src/handler.rs      # Handler<E>, HandlerError, validação do nome
  src/registry.rs     # Registry<E>, InMemoryRegistry<E>, LateRegistry<E>
  src/recorder.rs     # record, RecordError
  src/relay/          # mod, config, dispatch, ops (SQL), errors
  src/admin.rs        # failed_deliveries, live_deliveries_for, retry_event, retry_delivery, dismiss
  src/cleanup.rs      # prune_audit_log, prune_replay_audit, expire_terminal_events, run_once
  src/metrics.rs      # sample_gauges, metrics_loop
  src/schema.rs       # verify(&PgPool)
  tests/              # #[sqlx::test(migrations = "reference_sql")]
```

**Adiado** até o app de origem agendar a adoção (o primeiro adotante não usa): `record_scheduled`, `manually_resolve` e `markers.rs` (helpers send-then-mark sobre `outbox.processed_events`). As colunas e a tabela correspondentes já estão no SQL de referência, para o schema não mudar depois.

O `GRANT` depende do papel de banco de cada app, então vai como comentário-modelo:

```sql
-- GRANT USAGE ON SCHEMA outbox TO <papel_do_app>;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA outbox TO <papel_do_app>;
```

## 4. API

```rust
pub trait OutboxEvent: Serialize + DeserializeOwned + Send + Sync + 'static {
    const CURRENT_SCHEMA_VERSION: i32;
    const SUPPORTED_SCHEMA_VERSIONS: &'static [i32];
    fn event_type(&self) -> &str;
    fn aggregate_type(&self) -> &str;
    fn aggregate_id(&self) -> Uuid;
}

pub struct Envelope<E> {
    pub id: Uuid, pub schema_version: i32,
    pub event_type: String, pub aggregate_type: String, pub aggregate_id: Uuid,
    pub aggregate_version: Option<i64>,
    pub correlation_id: Option<Uuid>, pub causation_id: Option<Uuid>,
    pub occurred_at: DateTime<Utc>, pub payload: E,
}
impl<E: OutboxEvent> Envelope<E> {
    pub fn new(event: E) -> Self;                 // deriva tipo/agregado do payload
    pub fn caused_by(self, parent: &Envelope<E>) -> Self;
}

pub enum HandlerError { Transient(String), Permanent(String) }

#[async_trait]
pub trait Handler<E>: Send + Sync {
    async fn handle(&self, envelope: &Envelope<E>) -> Result<(), HandlerError>;
    fn name(&self) -> &'static str;
    fn subscribes_to(&self, event_type: &str) -> bool;
}

pub trait Registry<E>: Send + Sync {
    fn subscribers_for(&self, event_type: &str) -> Vec<String>;   // ordenado, sem duplicatas
    fn get(&self, handler_name: &str) -> Option<Arc<dyn Handler<E>>>;
    fn supported_names(&self) -> Vec<String>;
}

pub async fn record<E: OutboxEvent>(
    conn: &mut PgConnection, env: &Envelope<E>, handlers: &[String],
) -> Result<(), RecordError>;

pub fn spawn_relay<E: OutboxEvent>(
    pool: PgPool, registry: Arc<dyn Registry<E>>, cfg: RelayConfig,
) -> Result<RelayHandle, ConfigError>;
```

`spawn_relay` devolve `Err` em config inválida, em vez de entrar em pânico. A URL do listener vem de `RelayConfig::listen_url: Option<String>` (`None` = só polling).

O `payload` gravado é o `serde_json` do evento do app, sem embrulho adicional. Um app que já tenha essas tabelas com o mesmo formato adota a crate sem migrar dados.

### 4.1 Fronteira com a transação

`record` recebe `&mut PgConnection`, tipo concreto do sqlx, sem trait por cima. Uma `sqlx::Transaction` faz deref para ela, então o chamador passa `&mut *tx` de dentro do seu `pool.begin()`, junto com os helpers `*_tx` dos seus repositórios:

```rust
let mut tx = pool.begin().await?;
orders.save_tx(&mut tx, &order).await?;
audit.record_tx(&mut tx, order.id(), "placed").await?;
iris::record(&mut *tx, &Envelope::new(AppEvent::OrderPlaced { order_id }), &registry.subscribers_for("OrderPlaced")).await?;
tx.commit().await?;
```

Sem Unit of Work: o padrão é a transação nativa do sqlx, aberta pelo serviço e passada aos repositórios. Quando o envelope é a única escrita, basta chamar `record` numa conexão do pool.

A gravação do envelope, das entregas e do `pg_notify` é **um único statement** (CTE com dois INSERTs e o NOTIFY). Assim ela é atômica mesmo que o chamador passe uma conexão fora de transação. A atomicidade com a escrita do agregado continua sendo do chamador: mesma conexão, mesma transação. Qualquer `RecordError` deve propagar e derrubar a transação.

Casos de borda:
- zero assinantes: grava só uma linha de auditoria `completed`; nenhum handler ligado depois recebe esse evento;
- `record_scheduled` sem assinantes é erro;
- envelope cujo `event_type`/`aggregate_type`/`aggregate_id` não bate com o payload é rejeitado, assim como versão de schema não suportada.

### 4.2 O que é genérico e o que é do app

| Item | Na crate | No app |
|---|---|---|
| Evento e versões de schema | trait `OutboxEvent` | o `enum` de eventos e o `impl` |
| Handlers | trait `Handler<E>`, `HandlerError` | implementações e constantes de nome |
| Registro | em memória + ligação tardia (handler que também grava eventos) | o que registrar |
| Tabelas / schema / canal NOTIFY | fixos (`outbox.*`, canal `outbox_events`) | migrations, `CREATE SCHEMA`, `GRANT` |
| `RelayConfig` | struct, `Default`, `validate()` | de onde ler (env, arquivo) |
| Listener | `listen_url: Option<String>`; `None` = só polling | URL direta ao Postgres quando houver pooler em modo transação |
| Terminal / veneno | detecção e marcação | o que fazer: tela, alerta, runbook |
| Observabilidade | `tracing` com targets estáveis e `sample_gauges()` | heartbeat, sondas de consistência, alertas |
| Admin | `failed_deliveries`, `live_deliveries_for`, `retry_event`, `retry_delivery`, `dismiss`; toda ação grava auditoria | autorização, DTOs, rótulos, UI |
| Limpeza | funções de poda e `run_once(cfg)` | **agendar o laço (obrigatório**, senão `outbox.audit_log` cresce sem limite); poda de tabelas próprias |
| Marcadores send-then-mark | adiado (§3.2) | marcadores com metadados próprios |

Targets de log, que fazem parte do contrato público: `outbox`, `outbox.terminal` (um `error!` por entrega que vira terminal), `outbox_metric`, `outbox.slo.slow`, `outbox.slo.disabled_with_backlog`.

## 5. Semântica do relay

### 5.1 Claim e lease

- Um pool de workers limitado por semáforo (`concurrency`). Cada claim pede no máximo `1 + permits livres`, de modo que toda entrega reivindicada começa a rodar na hora.
- O claim é um `UPDATE ... FROM (SELECT ... FOR UPDATE OF d SKIP LOCKED)`: marca `lease_owner`, `lease_until = now() + lease_seconds`, `started_at`. Filtra por `handler_name = ANY(nomes que este binário conhece)` e `schema_version = ANY(versões suportadas)`, o que torna seguro um deploy com versões misturadas.
- Nenhuma conexão de banco fica presa durante a execução de um handler.
- Wake-up por `LISTEN/NOTIFY`, com polling como fallback (retries agendados, leases expiradas, listener caído).

### 5.2 Sucesso

`finalize` trava o evento pai primeiro, confirma a entrega com guarda `lease_owner = este worker` e olha as irmãs:
- alguma ainda pendente: só confirma;
- alguma em falha terminal: confirma e o evento fica para revisão;
- todas confirmadas: grava auditoria e apaga o evento (as entregas caem em cascata).

Se a lease já foi retomada por outro worker, o resultado é `Stale` e nada é alterado.

### 5.3 Falha, retry, veneno

| Situação | Efeito |
|---|---|
| `HandlerError::Transient` | `attempts + 1`; reagenda com `LEAST(max_backoff, base * 2^attempts + jitter)`; ao atingir `max_attempts`, terminal |
| `HandlerError::Permanent` | terminal imediato |
| Timeout | a task é abortada; conta como transitória. **O abort cancela a future, não a requisição já enviada.** |
| Panic | capturado; conta como transitória |
| Payload que não desserializa | terminal no próprio claim (código `deserialize`) |
| Handler desconhecido / versão não suportada | lease liberada sem consumir tentativa (rede de segurança; o filtro do claim já evita) |
| Processo cai com a lease em mãos | o reaper libera a lease e soma `lease_expiration_count`; ao atingir `max_lease_expirations`, terminal `lease_exhausted` |

Terminal significa `failed_at IS NOT NULL`. O evento permanece até uma ação de admin (`retry_event`, `retry_delivery`, `dismiss`) ou até expirar pela retenção.

### 5.4 Configuração

Defaults: `poll_interval_ms 5000`, `batch_size 25`, `concurrency 25`, `handler_timeout_secs 30`, `lease_seconds 120`, `max_attempts 10`, `max_lease_expirations 5`, `base_backoff_secs 5`, `max_backoff_secs 3600`, `release_backoff_secs 30`, `shutdown_grace_secs 30`, `reaper_interval_ms 5000`, `enabled true`.

`validate()` recusa combinações inseguras, em especial `lease_seconds < 2 * handler_timeout_secs + shutdown_grace_secs`. Config inválida deve impedir o boot.

`enabled = false` é um kill switch: o relay para, os produtores continuam gravando, e a métrica de fila acumulada com relay desligado dispara.

Shutdown: drena até `shutdown_grace_secs`, depois aborta. Leases **não** são liberadas no shutdown, porque chamadas externas podem estar em andamento; o reaper resolve.

### 5.5 Várias instâncias

O desenho já suporta: `SKIP LOCKED` no claim e no reaper, guarda de dono em ack e fail, um `worker_id` por processo. Rodar N réplicas do relay sobre o mesmo banco entrega cada linha uma vez por lease. Ordenação entre eventos é fraca por decisão: não há garantia de ordem por agregado.

## 6. SQLx 0.8 x 0.9

O ponto que decide: em 0.9, `sqlx::query` recebe `impl SqlSafeStr`. `&'static str` implementa o trait; uma `String` montada em runtime precisa de `AssertSqlSafe(..)`, que não existe em 0.8. Verificado no código-fonte da 0.9.1. **Hipótese ainda não verificada:** que o mesmo SQL estático compile em 0.8. Validar com um build de fumaça antes de qualquer feature `sqlx-08`.

| Opção | A favor | Contra |
|---|---|---|
| A. Features por versão (`sqlx-08`, `sqlx-09`) | os dois apps usam de imediato | matriz de CI dobrada desde o início para um consumidor que pode nunca vir; a API pública expõe tipos do sqlx, então as features são mutuamente exclusivas |
| B. Só 0.9; o app em 0.8 sobe de versão antes, como mudança separada | uma superfície só; o primeiro consumidor já está em 0.9 | a adoção pelo app em 0.8 fica atrás de um upgrade grande |
| C. Trait de storage, núcleo sem sqlx | pureza | o valor da crate é justamente o SQL; a fronteira transacional exporia o tipo de conexão de qualquer forma |

**Escolha: B, mantendo A barata.** Para isso:
1. todo SQL é `&'static str` (daí os nomes de tabela fixos);
2. só a API de runtime (`sqlx::query`, `.bind`, `Row::try_get`); nada de `query!`, então quem consome não precisa de cache `.sqlx/` nem de banco para compilar;
3. o uso de sqlx fica em poucos módulos.

## 7. Schema: referência e verificação

- `reference_sql/` é o schema canônico. O app copia para sua própria migration e é dono dela.
- `iris::schema::verify(&pool)` consulta `information_schema` (com `table_schema = 'outbox'`) e compara tabelas, colunas, tipos e nulabilidade com o esperado. Uso recomendado: um teste no CI do app, rodando contra as migrations do app. Opcionalmente no boot.
- Mudança de schema na crate é quebra de versão e vem com o SQL de expand/contract no `CHANGELOG.md`. A crate nunca depende de uma coluna nova no mesmo release em que ela aparece no SQL de referência, para que o app possa aplicar a migration antes de trocar o binário.

## 8. Idempotência: o que a crate não resolve

A entrega é **pelo menos uma vez**. Todo handler com efeito externo precisa de um mecanismo próprio. Padrões, do mais forte ao mais fraco:

| Padrão | Quando | Exemplo |
|---|---|---|
| Chave de idempotência do provedor | o provedor aceita | cobrança em gateway de pagamento com `envelope.id` como chave |
| Escrita condicional única | o efeito termina numa linha do próprio banco | `INSERT ... ON CONFLICT DO NOTHING` por `(tipo, source_event_id)` |
| Claim de estado no agregado | efeito irreversível sem chave no provedor | `UPDATE ... SET status='processing' WHERE status='pending'`, só segue quem afetou 1 linha |
| Chave determinística de armazenamento | upload de artefato | caminho derivado do id do agregado; reenviar sobrescreve |
| Send-then-mark (`markers`) | provedor sem chave, duplicata tolerável | envio de e-mail; uma duplicata possível por tentativa ambígua |

Caso difícil: chamada irreversível a um provedor externo (assinatura, pagamento) seguida de gravação local. Com claim de estado, uma reentrega encontra o agregado em `processing`. O handler **não pode simplesmente dar ack** (o agregado ficaria preso) nem repetir a chamada às cegas. O caminho seguro é verificar o resultado por um meio determinístico (o artefato existe na chave esperada? o provedor tem consulta por referência?) e, se não der para saber, marcar para revisão humana. Como a lease garante um único worker por entrega, uma reentrega significa que a tentativa anterior morreu ou estourou o timeout.

Regras que valem para todo handler com efeito irreversível:

- **Transições com guarda.** A passagem para o estado final é `UPDATE ... WHERE id = $1 AND status = $esperado`, e só segue quem afetou uma linha. Um upsert incondicional deixa a última escrita vencer: uma recuperação tardia poderia transformar um sucesso em falha. Se a guarda não aplica, o chamador desfaz a transação e não grava auditoria nem publica nada.
- **Reler depois de um claim falho.** Estado terminal: devolve `Ok`. Ainda em `processing`: segue o caminho de recuperação acima, nunca dá ack direto.
- **`Transient` sempre que o estado final não foi gravado**, antes ou depois do claim, inclusive quando a própria gravação do estado final falha. `Ok` só quando o estado lido é terminal ou o efeito está comprovadamente feito.
- **Reconciliador.** Uma entrega pode virar terminal (teto de tentativas ou de expirações de lease) com o agregado ainda aberto. Um laço periódico procura agregados parados em estado intermediário **sem entrega viva** (`iris::admin::live_deliveries_for`) e os leva à recuperação. Sem isso, a tela do usuário fica esperando para sempre.
- **Teto de idade antes da chamada irreversível.** Um item velho demais vai para falha sem chamar o provedor, para evitar um efeito tardio depois de o usuário ter desistido.
- **Recurso escasso** (número de série, crédito): alocação idempotente pelo id do agregado, e devolução na mesma transação da falha, só quando a falha aconteceu antes da chamada irreversível. Falha durante ou depois dela é ambígua e mantém o recurso.

Convenção de erros: falha de negócio que já virou estado no agregado devolve `Ok`. `Transient` é para falha de infraestrutura em que repetir é seguro. `Permanent` é para o que nunca vai funcionar.

## 9. Testes

Na crate, com `#[sqlx::test]` (um banco isolado por teste, execução em paralelo) e um evento de teste (`OrderPlaced`, `InvoicePaid`):

| Cenário | Como | Espera |
|---|---|---|
| Queda entre commit e relay | `record` + commit sem relay; depois sobe o relay | handler roda uma vez; evento apagado; auditoria `completed` |
| Rollback do produtor | `record` + drop da transação | nenhuma linha, nenhum NOTIFY |
| Queda do relay no meio da lease | claim, sem ack, `UPDATE lease_until` para o passado, reaper | lease liberada, contador sobe, reentrega; no teto, terminal |
| Entrega duplicada | handler conclui, outro worker retoma a lease antes do ack | handler roda duas vezes; primeiro ack é `Stale`; estado final único |
| Dois relays no mesmo banco | N eventos, dois `spawn_relay` | cada entrega tratada uma vez |
| Timeout, panic, permanente, payload ilegível | handlers de teste | código de erro e terminalidade corretos |
| Listener indisponível | `listen_url` inválida | entrega por polling |
| Shutdown | cancelar com handler em curso | drena no prazo; lease não liberada |
| Schema | `verify` contra `reference_sql` e contra uma cópia sem uma coluna | passa / falha |

No app, o que a crate não cobre: pontos de falha injetáveis dentro de cada handler com efeito externo (antes e depois de cada passo irreversível), com dublês que contam chamadas. O critério é sempre o mesmo: depois da reentrega, o efeito externo aconteceu no máximo uma vez e o estado final é coerente.

## 10. Versão e distribuição

- 0.x distribuída como dependência git fixada por **tag**. O `Cargo.lock` de cada app trava o commit, e cada app sobe de versão em PR próprio. Um bump feito por causa de um app não alcança o outro.
- Em 0.x, minor é quebra. Contam como quebra: schema de referência, formato JSON gravado, targets de log, defaults de `RelayConfig`.
- Publicação no crates.io depois que um segundo app adotar e a API tiver ficado estável por um período.

## 11. Caminhos de adoção

### 11.1 App com barramento em processo (o adotante)

Pré-requisito, independente da crate, **nesta ordem**:

1. Estado + auditoria na mesma transação local (o padrão `_tx` do §4.1) e transições com guarda (§8). Vem primeiro: sem isso, um sweeper processaria um item cuja criação devolveu erro ao usuário.
2. Alocação de recurso escasso idempotente pelo id do agregado (§8).
3. Sweeper simples. Republica o que ficou em `pending`. Item em `processing` é órfão só se ficou parado desde **antes do último boot** (exato com uma instância e handlers em processo, já que nenhum handler vivo começou antes do boot); nunca é reexecutado às cegas, e passa pela recuperação do §8. O teto de idade do §8 entra aqui.

Os métodos `_tx` só se testam contra Postgres real; os métodos sem transação continuam com seus fakes em memória.

| Fase | Conteúdo | Aceite | Rollback |
|---|---|---|---|
| A0 | Dependência; migration copiando o SQL de referência (com `GRANT` se o papel que roda as migrations não for o do runtime); `Serialize/Deserialize` + `impl OutboxEvent` no enum de eventos; fixture JSON por variante; relay ligado com registro vazio; laço de limpeza agendado; `schema::verify` no CI | deploy sem mudança de comportamento; gauges em zero; um `record` real em produção (evento sem assinantes, que só gera auditoria) para provar as permissões | reverter o binário (tabelas ficam, inertes) |
| A1 | Eventos de baixo risco primeiro (notificações: e-mail, webhook). O produtor grava o envelope na mesma transação do estado. **Todos os assinantes de um evento viram juntos; sem emissão dupla.** Handlers devolvem resultado tipado, nunca engolem a falha com `Ok`; o claim de uma tabela de entrega própria retoma linhas paradas em `sending` além de um prazo maior que o timeout do handler. Sweepers antigos continuam ligados | matar o processo após o commit e ver a notificação sair sozinha; provedor fora do ar gera retry sem afetar o estado; duplicata forçada não duplica o efeito | reverter o binário; envelopes pendentes esperam (o claim filtra por handlers conhecidos) e saem ao avançar de novo |
| A2 | Depois do soak, remover os sweepers que só existiam para recuperar evento perdido. Tabelas de entrega próprias podem ficar como marcador de idempotência | período sem terminais inexplicados | reverter o PR |
| A3 | O evento que dispara o efeito irreversível, por último. Handler ganha o caminho de recuperação e as regras do §8. **O sweeper não sai: vira o reconciliador do §8** ("sem entrega viva" substitui "antes do boot"). `handler_timeout` e `concurrency` definidos a partir de medição. Latência esperada: depois de uma queda, a reentrega só vem após `lease_until` mais o tick do reaper (com timeout de 60 s, uns 3 minutos); a tela precisa de um texto para esse intervalo | cenários de injeção de falha sem segunda chamada externa; entrega terminal forçada com o agregado aberto é resolvida pelo reconciliador | reverter o binário e republicar os itens `pending` |
| A4 | Remover o barramento em processo | nenhum `publish` em memória restante | reverter o PR |

### 11.2 App que já tem este outbox embutido (o de origem)

| Fase | Conteúdo | Aceite |
|---|---|---|
| O0 | Build de fumaça da crate em 0.8 (hipótese do §6). Depois: subir o app para 0.9 em mudança própria, ou adicionar a feature `sqlx-08` à crate | build e testes verdes |
| O0b | Mover as tabelas para o schema `outbox` em expand/contract. Não é pequeno: além do código, entram os testes com SQL cru, os scripts de operação e as entradas do cache offline do sqlx. Expand (uma migration, uma transação): `SET LOCAL lock_timeout` (o `ALTER TABLE` pede `ACCESS EXCLUSIVE` e o relay consulta a cada poucos segundos); `CREATE SCHEMA outbox`; `ALTER TABLE ... SET SCHEMA outbox` + `RENAME` (só metadado: índices, FKs e sequências acompanham a tabela); views simples com os nomes antigos no schema anterior, para o release em produção continuar funcionando; `GRANT` se o papel da migration for outro. Depois, o deploy do código que usa `outbox.*`. Contract, só depois de fechada a janela de rollback: remover as views. Plano B, se o lock através da view falhar: rodar o release antigo com o relay desligado durante a janela, para que pela view só passem INSERTs | release antigo e novo passam na suíte do outbox contra o banco migrado. **Testes obrigatórios através das views, ainda não verificados em banco:** claim com `FOR UPDATE ... SKIP LOCKED`, reaper, `finalize`, o CTE do `record`, INSERT que depende de defaults da tabela base, `ON CONFLICT`, e um processo antigo já em execução atravessando a migration (planos preparados em cache); `schema::verify` passa |
| O1 | Refatoração pura: os módulos internos viram reexports e adaptadores finos (`pub use iris::Handler as ...` com o evento do app). Portar para a crate o que foi adiado (§3.2). Handlers e produtores não mudam. Nenhuma migration além da O0b | a suíte do outbox, **como ficou depois da O0b**, passa sem novas edições; `schema::verify` passa contra o schema de produção; logs e defaults idênticos, salvo as mudanças de assinatura do §4 |

Rollback de O1: `git revert` de um PR. Correções de comportamento ficam para PRs separados.

## 12. Riscos

| Risco | Mitigação |
|---|---|
| A cópia na crate e o original divergem enquanto O1 não acontece | toda correção no original vira issue aqui; a suíte do original arbitra em O1 |
| Schema da crate muda e um app não acompanha | `schema::verify` no CI de cada app |
| Timeout curto aborta uma chamada externa em curso | medir antes; o handler trata reentrega como caso de recuperação |
| Relay desligado com fila crescendo | alerta `outbox.slo.disabled_with_backlog` |
| Schema `outbox` nasce sem permissão para o papel do app | `GRANT` em A0 e O0b; aceite com um `record` real |
| O pré-requisito do adotante escorrega para depois | transação + guarda primeiro, sempre; se faltar tempo, corta-se o ramo `pending` do sweeper |
| Crescimento de escopo | schema configurável, hooks e broker só com um terceiro consumidor concreto |

## 13. Fora de escopo em 0.x

Broker externo; garantia de ordem por agregado; nomes de tabela ou schema configuráveis; outros bancos; trait de observer/callbacks; execução de migrations pela crate; UI de administração.

## Histórico

- 2026-11-28: versão inicial.
- 2026-11-28: revisão após revisão independente e decisões do dono: schema `outbox` com `CREATE SCHEMA`/`GRANT` no app; sem Unit of Work e sem abstração do sqlx (padrão `_tx`); transições com guarda, regra `Transient`, releitura após claim falho, reconciliador mantido, teto de idade; v0.1 enxugada (agendamento, resolução manual e marcadores adiados); `spawn_relay` devolve `Result`; O0b dimensionada com plano B.
