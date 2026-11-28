# `iris`: plano de extração e adoção de um outbox transacional

**Status:** proposta · **Alvo:** Rust, PostgreSQL, SQLx 0.9, Tokio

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
| SQLx | A série 0.x mira **só SQLx 0.9**. Todo SQL é `&'static str`, o que mantém barata uma feature `sqlx-08` futura (§6). |
| Tabelas | Nomes fixos num schema próprio, `outbox`: `outbox.events`, `outbox.deliveries`, `outbox.audit_log`, `outbox.replay_audit`, `outbox.processed_events`. Isola as tabelas da crate e permite permissões por schema. Não configurável em 0.x. |
| Migrations | Pertencem a cada app. A crate não cria nem altera tabelas; traz SQL de referência e uma verificação de compatibilidade. |
| Fronteira transacional | `record(conn: &mut PgConnection, ...)`: o envelope entra na transação de quem chama. |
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
-- outbox_audit_log: trilha sem payload (ids, handlers_ok, resolution, resolved_by, note)
-- outbox_replay_audit: quem reexecutou qual evento, quando e por quê
```

Regras do modelo:

- Uma linha em `outbox.events` existe **só enquanto o evento não está resolvido**. Toda resolução (todos os handlers confirmaram, descarte, resolução manual, expiração) apaga a linha e deixa o registro em `outbox.audit_log`.
- Cada handler tem sua própria linha em `outbox_deliveries`, com retry e estado independentes.
- `handler_name` é contrato persistido: `[a-z0-9_]{1,64}`. Renomear um handler é adicionar o novo e drenar o antigo.

### 3.2 Layout da crate

```
iris/
  reference_sql/0001_outbox.sql
  reference_sql/0002_processed_events.sql   # opcional (marcadores de idempotência)
  src/event.rs        # OutboxEvent, Envelope<E>
  src/handler.rs      # Handler<E>, HandlerError
  src/registry.rs     # Registry<E>, InMemoryRegistry<E>, LateRegistry<E>
  src/recorder.rs     # record, record_scheduled, RecordError
  src/relay/          # mod, config, dispatch, ops (SQL), errors
  src/admin.rs        # failed_deliveries, retry_event, retry_delivery, dismiss, manually_resolve
  src/cleanup.rs      # podas e expiração de terminais
  src/metrics.rs      # sample_gauges, metrics_loop
  src/markers.rs      # send-then-mark
  src/schema.rs       # verify(&PgPool)
  tests/              # #[sqlx::test(migrations = "reference_sql")]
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
pub async fn record_scheduled<E: OutboxEvent>(
    conn: &mut PgConnection, env: &Envelope<E>, handlers: &[String], deliver_at: DateTime<Utc>,
) -> Result<(), RecordError>;

pub fn spawn_relay<E: OutboxEvent>(pool: PgPool, registry: Arc<dyn Registry<E>>, cfg: RelayConfig) -> RelayHandle;
```

O `payload` gravado é o `serde_json` do evento do app, sem embrulho adicional. Um app que já tenha essas tabelas com o mesmo formato adota a crate sem migrar dados.

### 4.1 Fronteira com a transação (e com um Unit of Work)

`record` recebe `&mut PgConnection`. Uma `sqlx::Transaction` faz deref para ela, então os três estilos funcionam:

```rust
// transação do chamador
let mut tx = pool.begin().await?;
orders.save_tx(&mut tx, &order).await?;
iris::record(&mut *tx, &Envelope::new(AppEvent::OrderPlaced { order_id }), &registry.subscribers_for("OrderPlaced")).await?;
tx.commit().await?;

// Unit of Work do app, se houver: uow.outbox() devolve um wrapper sobre &mut PgConnection
```

A crate não conhece `Uow`. Se o app tem um, ele expõe o outbox como mais um repositório emprestando a mesma conexão.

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
| Tabelas / schema / canal NOTIFY | fixos (`outbox.*`, canal `outbox_events`) | migrations |
| `RelayConfig` | struct, `Default`, `validate()` | de onde ler (env, arquivo) |
| Listener | `listen_url: Option<String>`; `None` = só polling | URL direta ao Postgres quando houver pooler em modo transação |
| Terminal / veneno | detecção e marcação | o que fazer: tela, alerta, runbook |
| Observabilidade | `tracing` com targets estáveis e `sample_gauges()` | heartbeat, sondas de consistência, alertas |
| Admin | consultas e ações com trilha de auditoria | autorização, DTOs, rótulos, UI |
| Limpeza | funções de poda e `run_once(cfg)` | laço e horário; poda de tabelas próprias |
| Marcadores send-then-mark | helpers sobre `outbox.processed_events` | marcadores com metadados próprios |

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

Terminal significa `failed_at IS NOT NULL`. O evento permanece até uma ação de admin (`retry_event`, `retry_delivery`, `dismiss`, `manually_resolve`) ou até expirar pela retenção.

### 5.4 Configuração

Defaults: `poll_interval_ms 5000`, `batch_size 25`, `concurrency 25`, `handler_timeout_secs 30`, `lease_seconds 120`, `max_attempts 10`, `max_lease_expirations 5`, `base_backoff_secs 5`, `max_backoff_secs 3600`, `release_backoff_secs 30`, `shutdown_grace_secs 30`, `reaper_interval_ms 5000`, `enabled true`.

`validate()` recusa combinações inseguras, em especial `lease_seconds < 2 * handler_timeout_secs + shutdown_grace_secs`. Config inválida deve impedir o boot.

`enabled = false` é um kill switch: o relay para, os produtores continuam gravando, e a métrica de fila acumulada com relay desligado dispara.

Shutdown: drena até `shutdown_grace_secs`, depois aborta. Leases **não** são liberadas no shutdown, porque chamadas externas podem estar em andamento; o reaper resolve.

### 5.5 Várias instâncias

O desenho já suporta: `SKIP LOCKED` no claim e no reaper, guarda de dono em ack e fail, um `worker_id` por processo. Rodar N réplicas do relay sobre o mesmo banco entrega cada linha uma vez por lease. Ordenação entre eventos é fraca por decisão: não há garantia de ordem por agregado.

## 6. SQLx 0.8 x 0.9

O ponto que decide: em 0.9, `sqlx::query` recebe `impl SqlSafeStr`. `&'static str` implementa o trait; uma `String` montada em runtime precisa de `AssertSqlSafe(..)`, que não existe em 0.8. Portanto SQL estático compila nas duas versões, e SQL dinâmico não.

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
- `iris::schema::verify(&pool)` consulta `information_schema` e compara tabelas, colunas, tipos e nulabilidade com o esperado. Uso recomendado: um teste no CI do app, rodando contra as migrations do app. Opcionalmente no boot.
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

Pré-requisito, independente da crate: fechar os dual-writes mais graves com transação local (estado + auditoria juntos), tornar idempotente qualquer alocação de recurso escasso por id do agregado, e ter um sweeper simples que republique o que ficou em `pending`. Itens parados em `processing` não são reexecutados às cegas (§8).

| Fase | Conteúdo | Aceite | Rollback |
|---|---|---|---|
| A0 | Dependência; migration copiando o SQL de referência; `Serialize/Deserialize` + `impl OutboxEvent` no enum de eventos; fixture JSON por variante; relay ligado com registro vazio; `schema::verify` no CI | deploy sem mudança de comportamento; gauges em zero | reverter o binário (tabelas ficam, inertes) |
| A1 | Eventos de baixo risco primeiro (notificações: e-mail, webhook). O produtor grava o envelope na mesma transação do estado. **Todos os assinantes de um evento viram juntos; sem emissão dupla.** Sweepers antigos continuam ligados | matar o processo após o commit e ver a notificação sair sozinha; provedor fora do ar gera retry sem afetar o estado; duplicata forçada não duplica o efeito | reverter o binário; envelopes pendentes esperam (o claim filtra por handlers conhecidos) e saem ao avançar de novo |
| A2 | Depois do soak, remover os sweepers que só existiam para recuperar evento perdido. Tabelas de entrega próprias podem ficar como marcador de idempotência | período sem terminais inexplicados | reverter o PR |
| A3 | O evento que dispara o efeito irreversível, por último. Handler ganha o caminho de recuperação do §8. `handler_timeout` e `concurrency` definidos a partir de medição | cenários de injeção de falha sem segunda chamada externa | reverter o binário e republicar os itens `pending` |
| A4 | Remover o barramento em processo | nenhum `publish` em memória restante | reverter o PR |

### 11.2 App que já tem este outbox embutido (o de origem)

| Fase | Conteúdo | Aceite |
|---|---|---|
| O0 | Resolver a versão do SQLx: subir o app para 0.9 em mudança própria, ou adicionar a feature `sqlx-08` à crate | build e testes verdes |
| O0b | Mover as tabelas para o schema `outbox` em expand/contract. Expand: `CREATE SCHEMA outbox`, `ALTER TABLE ... SET SCHEMA outbox` + `RENAME` (só metadado: índices, FKs e sequências acompanham a tabela) e, no schema antigo, views simples com os nomes antigos, para o release em produção continuar funcionando durante a troca. Contract, em deploy separado: remover as views depois que nenhum código usa os nomes antigos | release antigo e novo passam na suíte do outbox contra o banco migrado (inclusive o `FOR UPDATE SKIP LOCKED` do relay através da view, que precisa de teste próprio); `schema::verify` passa |
| O1 | Refatoração pura: os módulos internos viram reexports e adaptadores finos (`pub use iris::Handler as ...` com o evento do app). Handlers e produtores não mudam. Nenhuma migration além da O0b | a suíte existente do outbox passa sem edição; `schema::verify` passa contra o schema de produção; logs e defaults idênticos |

Rollback de O1: `git revert` de um PR. Correções de comportamento ficam para PRs separados.

## 12. Riscos

| Risco | Mitigação |
|---|---|
| A cópia na crate e o original divergem enquanto O1 não acontece | toda correção no original vira issue aqui; a suíte do original arbitra em O1 |
| Schema da crate muda e um app não acompanha | `schema::verify` no CI de cada app |
| Timeout curto aborta uma chamada externa em curso | medir antes; o handler trata reentrega como caso de recuperação |
| Relay desligado com fila crescendo | alerta `outbox.slo.disabled_with_backlog` |
| Crescimento de escopo | schema configurável, hooks e broker só com um terceiro consumidor concreto |

## 13. Fora de escopo em 0.x

Broker externo; garantia de ordem por agregado; nomes de tabela ou schema configuráveis; outros bancos; trait de observer/callbacks; execução de migrations pela crate; UI de administração.
