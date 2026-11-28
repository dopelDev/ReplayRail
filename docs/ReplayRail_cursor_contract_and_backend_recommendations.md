# ReplayRail — Contrato de cursores y recomendaciones de arquitectura

> **Estado:** PROPUESTA técnica para revisión, no especificación aprobada.  
> **Fecha:** 2026-11-28  
> **Proyecto:** [dopelDev/ReplayRail](https://github.com/dopelDev/ReplayRail)  
> **Baseline:** versión 0.3.0 en `main`, commit [`1cfe2bd`](https://github.com/dopelDev/ReplayRail/commit/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e).  
> **Alcance:** diseño, fiabilidad, compatibilidad y pruebas de los cursores; recomendaciones para consolidar los backends y evolucionar el contrato de almacenamiento.  
> **Idioma:** español; nombres de interfaces y conceptos técnicos conservados en inglés.

## 1. Resumen ejecutivo

ReplayRail proporciona persistencia, distribución y recuperación de eventos realtime para aplicaciones Python con WebSockets. En 0.3.0 deja de depender exclusivamente de Redis Streams: incorpora `PostgresEventStore` y una suite de pruebas compartida por los backends de memoria, Redis y PostgreSQL.

El cursor es una parte fundamental del contrato público de ReplayRail, no un detalle de implementación. Permite a un consumidor reanudar la lectura desde su última posición procesada, recuperar eventos durante una desconexión y pasar del replay histórico a la entrega en tiempo real sin omisiones silenciosas.

Una implementación incorrecta puede perder eventos para un consumidor aun cuando estos estén correctamente persistidos. Por ello, la corrección del cursor debe ser una condición previa para aceptar cualquier backend nuevo.

Las prioridades propuestas son:

- **P0:** corregir o descartar mediante pruebas la carrera entre retención y lectura; establecer las garantías y los límites explícitos del cursor.
- **P0:** preservar el orden de visibilidad y la continuidad entre replay y live en todos los backends.
- **P1:** abordar el alcance de los cursores (canal, almacenamiento y generación), los cursores futuros y el mantenimiento de los registros de idempotencia.
- **P1:** definir una abstracción de cursores y retención antes de incorporar NATS JetStream o Kafka/Redpanda, manteniendo la compatibilidad de los clientes existentes.
- **P2:** medir el rendimiento y evaluar capacidades adicionales, como la participación en transacciones PostgreSQL de la aplicación.

No se propone reemplazar el core, convertir ReplayRail en un sistema de Event Sourcing ni implementar un Transactional Outbox dentro de la librería. Se busca fortalecer su contrato de entrega realtime y separar las garantías comunes de las capacidades específicas de cada backend.

## 2. Estado de referencia y decisiones existentes

La revisión se basa en el commit de release 0.3.0 y en los commits inmediatamente anteriores:

| Commit | Cambio relevante |
| --- | --- |
| [`672f688`](https://github.com/dopelDev/ReplayRail/commit/672f688be6b50a458b327af19a55852df3c3abb9) | Suite común de pruebas de almacenamiento. |
| [`a5363f6`](https://github.com/dopelDev/ReplayRail/commit/a5363f6cd67c78ec0543b5d8ec2eeab634dca4ce) | Implementación de `PostgresEventStore` sobre `asyncpg`. |
| [`d41e24b`](https://github.com/dopelDev/ReplayRail/commit/d41e24b6ff7d3d700f99986a5af456da306ffac1) | Release 0.2.31; cierre del objetivo PostgreSQL. |
| [`1cfe2bd`](https://github.com/dopelDev/ReplayRail/commit/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e) | Preparación de release 0.3.0 y notas de actualización. |

El mensaje del último commit reporta 253 tests aprobados, verificaciones de Ruff y Mypy, construcción del paquete y validación con Twine. Estos resultados son los reportados por el repositorio; no fueron reproducidos durante esta revisión.

### 2.1. Aspectos que deben conservarse

- Separación entre `event_id` (identidad lógica) e `id` (posición de almacenamiento).
- Interfaz `EventStore` y suite de pruebas reutilizable.
- `latest_cursor()` como mecanismo para resolver una posición live estable.
- Replay exclusivo: recuperar eventos estrictamente posteriores a `after`.
- Fanout compartido por canal y por proceso, con recuperación de consumidores lentos.
- `replay_complete` y errores explícitos de recuperación, incluyendo `4410` (`replay_window_expired`).
- PostgreSQL: bloqueo transaccional por canal para ordenar publicaciones, con cursor `milliseconds-sequence` compatible con el formato utilizado por Redis.
- PostgreSQL: `LISTEN/NOTIFY` como señal de despertar; las tablas siguen siendo la fuente de verdad del historial de eventos.

La publicación en PyPI y las garantías bajo fallos reales de infraestructura no se dan por verificadas en este documento.

## 3. El cursor como contrato central del proyecto

### 3.1. Identidad, posición y progreso

| Concepto | Significado | No debe utilizarse como |
| --- | --- | --- |
| `event_id` | Identificador lógico estable; puede existir antes de publicar. | Cursor de recuperación. |
| `ReplayEvent.id` | Posición de una entrada almacenada en su dominio de ordenamiento. | Identidad universal del evento, fecha de negocio o número de transacción. |
| `last_event_id` | Última posición que el cliente ha aplicado correctamente. | Confirmación de que el servidor solo envió el evento una vez. |
| `created_at` | Momento de creación del evento, útil para trazabilidad. | Orden garantizado de commit o de entrega. |
| `latest_cursor()` | Punto de corte visible para iniciar una lectura o delimitar el replay. | Confirmación del procesamiento de un cliente. |

Un mismo `event_id` puede tener más de una posición si se publica sin deduplicación o fuera de la ventana de idempotencia. Una posición nunca debe interpretarse como un identificador lógico que funciona entre distintos canales o backends.

El progreso del consumidor debe reflejar los eventos realmente procesados, no los que el backend ha almacenado, el servidor ha leído o el WebSocket ha enviado. Si el procesamiento es concurrente, no se debe avanzar el checkpoint por encima de un evento anterior todavía pendiente.

### 3.2. Invariante de seguridad

**Propuesta de garantía:**

> Dado un canal y un cursor de recuperación válido para su historial, ReplayRail debe devolver los eventos posteriores que le corresponden en el orden definido por ese canal, sin omisiones silenciosas. Si el historial necesario ya no puede recuperarse con seguridad, debe informar explícitamente que se requiere resincronización o que el cursor no es válido.

Esta garantía se aplica dentro de la ventana de retención, bajo las garantías de persistencia del backend y las políticas de recuperación documentadas. No promete entrega exactly-once al frontend, disponibilidad permanente ni recuperación de datos destruidos por un fallo que supere la durabilidad configurada.

La propiedad crítica es que un evento confirmado no pueda aparecer tardíamente por detrás de un cursor que un consumidor ya avanzó, salvo que el consumidor reciba una señal explícita de invalidación del historial.

### 3.3. Orden no significa consecutividad

Un cursor creciente no tiene que aumentar de uno en uno. Redis utiliza tiempo y secuencia; PostgreSQL puede reproducir ese formato; JetStream puede filtrar mensajes de otros subjects; Kafka puede contener huecos en los offsets visibles.

Por ejemplo, `101 → 103 → 105` no demuestra por sí solo que haya pérdida de eventos. La detección de pérdida debe basarse en las garantías del almacenamiento, sus límites de retención y la identidad del historial, no en la aritmética de las posiciones.

El orden que ofrece ReplayRail es el de publicación visible por canal, no necesariamente el orden causal de las operaciones de negocio. Si la aplicación necesita este último, debe definir versiones, secuencias por agregado o reglas de publicación en su Outbox.

### 3.4. Alcance e identidad del historial

Una posición debe interpretarse en un **dominio de orden** que identifique, como mínimo de forma lógica:

- el backend y la instancia o namespace de almacenamiento;
- el canal o dominio físico al que pertenece;
- la generación del historial (epoch) cuando se elimina, reconstruye, restaura o reemplaza;
- la posición dentro de ese historial.

No todos estos campos deben aparecer en el texto del cursor. Pueden mantenerse en metadatos del almacenamiento o en un token versionado. Lo importante es que el sistema no trate como recuperable una posición que pertenece a otro historial incompatible.

Un cursor no es una credencial ni sustituye al hook de autorización. Si se utiliza un token firmado, su firma protege la integridad, pero no concede acceso al canal. El tamaño, formato y rango de los valores deben validarse antes de ejecutar consultas o llamadas al backend.

## 4. Semántica común que deben implementar los backends

| Operación o concepto | Contrato propuesto |
| --- | --- |
| `publish(event)` | Devuelve la posición de un evento una vez confirmada la publicación según las garantías del backend. Un rollback no expone una entrada no confirmada. |
| `replay(channel, after, limit)` | Devuelve hasta `limit` eventos posteriores a `after`, en orden, o informa que no puede continuar de forma segura. |
| `read(channel, after, block_ms, limit)` | Aplica la misma semántica de posición y retención que `replay`, con espera opcional. |
| `latest_cursor(channel)` | Devuelve un punto de corte visible y estable para una lectura posterior; no un ID reservado o todavía no confirmado. |
| `after=None` / inicio earliest | Empieza desde el historial conservado, no desde un archivo histórico infinito. |
| `0-0` | Sentinela de inicio actualmente admitido. Debe conservar su semántica de compatibilidad; no constituye prueba de que no se haya eliminado historial. |
| `$` / inicio latest | Se resuelve una sola vez a una posición concreta por inicio de lectura o suscripción. No se reevalúa en cada iteración de un bucle live. |
| `block_ms` | En el contrato de `EventStore.read()`: `None` no espera, `0` espera indefinidamente, un valor positivo espera hasta ese plazo (según los límites de I/O documentados). |
| Cursor inválido | No se convierte silenciosamente en earliest o latest. |
| Cursor expirado | Señala que se necesita resincronización, usando el error de dominio correspondiente. |
| Cursor de otro historial | Debe ser rechazado o exigir un reset explícito cuando pueda detectarse. |
| Cursor posterior a la posición válida | Debe distinguirse de un cursor legítimo al final del historial. Se recomienda rechazo o resincronización, según contrato documentado. |

`ReplayRail.read()` puede resolver sus propios valores predeterminados antes de invocar al store; no confundir esa conveniencia con el significado de `None` en el contrato de bajo nivel.

### 4.1. Retención y lectura coherentes

Validar la ventana de retención y recuperar eventos deben formar una operación lógicamente coherente. No es suficiente llamar a `earliest_cursor()` o validar el cursor al conectar si, durante el replay, otros procesos pueden eliminar el historial.

Es válido ser conservador y exigir una resincronización cuando no se pueda demostrar la continuidad. No es válido entregar una secuencia truncada como si fuera una recuperación completa.

La comprobación debe considerar cada lote, incluyendo lecturas que devuelvan menos de `limit`, lecturas vacías, limpieza total, retención concurrente y cambios de generación. Se debe documentar qué condiciones puede detectar cada backend y qué casos quedan fuera de su garantía.

### 4.2. Transición replay → live

```mermaid
flowchart LR
    A[Cursor del cliente] --> B[Capturar limite visible H]
    B --> C[Recuperar eventos hasta H]
    C --> D[replay_complete]
    D --> E[Entregar eventos posteriores a H]
    C --> F[Detectar perdida de historial]
    F --> G[Resync explicito]
```

El flujo es conceptual: puede implementarse mediante una lectura continua desde el cursor, una cola de fanout y un punto de corte estable. Si se utilizan lectores históricos y live distintos, hay que coordinar su solapamiento, eliminar duplicados de posición y evitar huecos. `replay_complete` no debe emitirse mientras existan eventos históricos pendientes hasta el límite inicial.

Ante `4429` o una desconexión, el cliente utiliza su último cursor procesado. Ante `4410` o un cambio de generación, debe obtener un nuevo estado de referencia de la aplicación. La resincronización desde una API requiere coordinar snapshot y stream (por ejemplo, checkpoint consistente o versiones de entidades); no se debe asumir que consultar el estado y conectarse posteriormente a latest elimina por sí solo la carrera entre ambos pasos.

## 5. Adaptación a cada backend

### 5.1. Comparación

| Backend | Posición nativa o propuesta | Dominio ordenado | Riesgo principal |
| --- | --- | --- | --- |
| Memory (actual) | `ms-seq` | Canal de la instancia | Historial perdido al reiniciar; útil para tests y desarrollo, no para durabilidad. |
| Redis Streams (actual) | ID `ms-seq` | Stream/key | Trimming concurrente, reinicios, reutilización de claves y uso repetido de `$`. |
| PostgreSQL (actual) | `ms-seq` generado por el store | Canal | Orden de commit, snapshot de lectura y contención del bloqueo por canal. |
| NATS JetStream (futuro) | Stream sequence | Stream, filtrado por subject | Confundir secuencias de stream/consumer, retención filtrada y recreación de streams. |
| Kafka/Redpanda (futuro) | Topic, partición y offset | Partición | Ausencia de orden total entre particiones, reasignación del canal y offsets no recuperables. |

### 5.2. Redis Streams

Redis proporciona cursores crecientes dentro de una clave stream. La implementación utiliza `XADD`, `XRANGE`, `XREAD` y `XREVRANGE` y debe conservar sus ventajas sin trasladar detalles innecesarios de Redis al core.

Requisitos específicos:

- Resolver `$` a un ID concreto para el inicio live y continuar desde el último ID leído; conservar `latest_cursor()`.
- No utilizar el timestamp del ID como reloj de negocio ni deducir pérdidas a partir de saltos numéricos.
- Revisar la carrera entre la consulta de retención y `XRANGE`, y las comprobaciones asociadas a `XREAD`. La implementación revisada realiza comprobaciones separadas y, en ciertas lecturas live, comprueba la retención cuando el lote está lleno. Deben verificarse explícitamente los casos de lote parcial, historial eliminado y trimming entre operaciones.
- Evaluar una consulta atómica mediante Lua para validar retención y recuperar un lote con `XRANGE`. Como las operaciones bloqueantes no deben ejecutarse dentro del script, un diseño alternativo puede usar `XREAD` como señal de disponibilidad y realizar después la lectura coherente, o implementar una comprobación conservadora mediante watermarks. Medir costes antes de elegir.
- Documentar el impacto de AOF/RDB, replicación, failover, eviction y eliminación/recreación de una clave. Un ID sintácticamente válido no garantiza que se trate del mismo historial después de una restauración.

La idempotencia de Redis se apoya en `event_id`, fingerprint y TTL. Si la clave expira o se pierde, pueden aparecer nuevas entradas para un mismo evento lógico. Si el historial se recorta antes que la clave de idempotencia, se puede devolver una posición que ya no es recuperable. No son propiedades del cursor y deben documentarse por separado.

### 5.3. PostgreSQL

La implementación 0.3.0 ya evita el problema de asignar un cursor con `BIGSERIAL` y confirmar las transacciones fuera de orden.

`replayrail_channels` actúa como punto de serialización por canal. `_NEXT_ID` obtiene un ID a partir del reloj de la base de datos y la posición anterior, mantiene la monotonía aunque retroceda el reloj y bloquea la fila hasta el commit. La asignación, inserción, retención y notificación pertenecen a la misma transacción.

```text
Transacción A: lock(channel) → asignar ID A → INSERT → COMMIT
Transacción B:       espera a A              → lock → ID B → COMMIT
```

Así, un lector no puede observar B antes que A por un commit fuera de orden en el mismo canal. Si A hace rollback, el avance de su posición también se revierte. Esto no implica que los identificadores sean numéricamente consecutivos: el componente temporal puede saltar.

**Recomendaciones:**

- Conservar el bloqueo por canal y el reloj de base de datos para garantizar el orden de visibilidad. No sustituirlo por `BIGSERIAL`, `IDENTITY`, `created_at` o UUIDv7 sin demostrar una garantía equivalente.
- En `_events_after()`, unificar la consulta del evento más antiguo y la recuperación del lote bajo un mismo snapshot, o usar una transacción corta `REPEATABLE READ` para ambas. No mantener esa transacción abierta mientras se espera `NOTIFY`.
- Mantener `LISTEN/NOTIFY` como señal de despertar, no como almacenamiento. Conservar la suscripción antes de consultar y la recuperación del listener; probar notificaciones perdidas, reconexión y expiración durante esperas finitas e indefinidas.
- Definir la identidad de generación para restauraciones, limpieza y recreación de canales. Validar valores fuera del rango permitido por las columnas `bigint` de forma explícita.
- Medir latencia y throughput de un canal muy activo frente a múltiples canales. La fila de control es deliberadamente un punto de contención por canal.
- Incorporar una política de limpieza para las filas expiradas de `replayrail_event_ids`, sin eliminar registros cuya ventana de deduplicación siga vigente. Evaluar un índice sobre `expires_at` y borrados por lotes o un mantenimiento externo documentado.

El store PostgreSQL actual usa sus propias transacciones, aunque comparta servidor o pool con la aplicación. No elimina el Dual Write Problem de negocio. La futura opción de publicar dentro de la transacción de la aplicación podría sustituir el Outbox externo para ese caso, pero debe preservar el orden de cursores, no exponer eventos antes del commit y evitar mantener bloqueos de canal durante transacciones excesivamente largas. Se debe evaluar por separado.

### 5.4. NATS JetStream (propuesta futura)

Utilizar JetStream, no Core NATS, como almacenamiento recuperable. El cursor debe representar la **stream sequence** persistida, no la consumer sequence que depende de entregas y del estado de cada consumidor.

Si varios subjects comparten un stream, la secuencia puede incluir posiciones que pertenecen a otros canales. La ausencia de esas posiciones en un replay filtrado es normal.

Requisitos para el adaptador:

- Definir una relación estable y no ambigua entre `channel` de ReplayRail, subject y stream de JetStream; evitar colisiones de nombres al transformar caracteres.
- Reanudar desde la posición posterior al último evento del canal, utilizando el filtro de subject adecuado.
- Elegir una retención compatible con múltiples lectores independientes, por ejemplo `LimitsPolicy`; no depender de una política que elimina mensajes al recibir ACK de un consumidor si otros todavía necesitan replay.
- Diferenciar los huecos producidos por el filtrado de una pérdida de mensajes pertinentes. Los límites globales del stream no siempre permiten demostrar la continuidad de un subject; evaluar metadatos por subject, watermarks de eliminación o una política explícitamente conservadora de resync.
- Controlar la vida de los consumidores utilizados internamente, sin convertir la posición de un consumer en el checkpoint del cliente WebSocket.
- Invalidar las posiciones cuando se recree o remapee un stream de forma incompatible.

`Nats-Msg-Id` puede ayudar a deduplicar publicaciones dentro de una ventana configurada. No equivale automáticamente a la validación de fingerprint y conflictos del contrato actual de ReplayRail. Si no se puede reproducir esa semántica, declarar la capacidad como limitada u opcional y adaptar los tests del contrato de forma explícita, sin falsear las garantías.

### 5.5. Kafka / Redpanda (propuesta futura)

Kafka ofrece offsets ordenados dentro de cada partición, no un orden total de todas las particiones de un topic. Por tanto, el contrato actual de orden por canal requiere una decisión de modelado antes de escribir el backend.

**Estrategia inicial recomendada:** un canal pertenece a una única partición estable durante la vida de su historial. Un topic puede compartir muchas particiones y una partición puede contener muchos canales, por lo que el store debe filtrar las entradas correspondientes. Evitar por defecto un topic por canal si el número de canales puede ser alto.

La posición debe identificar el topic, la partición y el offset, directa o indirectamente. El cliente guarda el offset del último evento procesado; la API del consumidor Kafka expresa normalmente la siguiente posición de lectura, por lo que el adaptador debe convertir correctamente entre ambas convenciones. El siguiente offset puede no contener un registro visible.

Requisitos para el adaptador:

- Mantener estable el mapeo canal → partición. Aumentar el número de particiones o cambiar el particionador puede cambiar el mapeo basado en hash; se necesita asignación estable o migración explícita con un nuevo historial.
- No comparar offsets entre particiones distintas. Si en el futuro se permite un canal repartido, se necesitará un cursor compuesto (posiciones por partición) y un contrato de orden diferente; no forzar esa complejidad en la primera implementación.
- Utilizar `read_committed` cuando los productores usan transacciones. El límite del replay debe respetar el final visible (Last Stable Offset) y no adelantar posiciones aún no confirmadas; considerar que ese límite se expresa como una frontera exclusiva de lectura.
- Distinguir huecos legítimos de pérdidas por retención. Examinar el log start offset y las políticas de limpieza; para replay íntegro, evitar log compaction sobre registros que deban recuperarse individualmente. En topics compartidos, un límite de retención puede requerir una decisión conservadora para el canal filtrado.
- Detectar cambios de identidad del topic, restauraciones, truncamientos o cambios de generación; el offset por sí solo no garantiza continuidad después de estos eventos.
- No confundir el commit de offsets de un consumer group con el cursor de un cliente WebSocket. Un consumidor de fanout no debe privar a otro proceso de los eventos que necesita entregar.

La idempotencia nativa del productor Kafka protege ciertos reintentos del productor, no todas las publicaciones posteriores con el mismo `event_id` desde un Outbox. Se debe especificar cómo se reproducirá la deduplicación lógica y la detección de conflictos, o declarar sus límites como capacidades del adaptador.

## 6. Evolución del contrato: formato común frente a cursor opaco

En 0.3.0, la validación y comparación del core están ligadas al formato Redis `milliseconds-sequence`. PostgreSQL lo reproduce deliberadamente. Esto reduce el coste de migración de clientes actuales y es una decisión razonable para los backends existentes.

Antes de NATS o Kafka se propone un diseño específico para separar la semántica pública del formato de almacenamiento. **Que el cursor sea opaco para el cliente no exige que se codifique ni que todos los backends tengan el mismo formato.** El cliente solo debe almacenar el string y devolverlo sin interpretarlo.

### 6.1. Alternativas a evaluar

| Alternativa | Ventaja | Limitación |
| --- | --- | --- |
| Mantener `ms-seq` para todos los stores | Compatibilidad inmediata con el core. | Puede forzar traducciones artificiales, perder identidad del dominio y dificultar Kafka. |
| Cursor nativo por store + operaciones delegadas | Permite aprovechar las primitivas de cada backend. | Requiere adaptar comparación, validación, fanout y control de alcance. |
| Token opaco versionado | Facilita incluir generación, dominio y versión; deja evolucionar el formato. | Requiere política de compatibilidad, tamaño, validación y potencialmente autenticidad del token. |

Recomendación: adoptar primero la opacidad como contrato del cliente y delegar la interpretación al backend. Evaluar un token versionado únicamente cuando sea necesario para resolver alcance, evolución o migración. No cambiar de inmediato los cursores existentes sin un plan de compatibilidad.

Un posible token decodificado (ejemplo de diseño, no formato aprobado):

```json
{
  "version": 1,
  "backend": "postgresql",
  "namespace": "replayrail-production",
  "channel": "restaurant:123:orders",
  "generation": "epoch-01",
  "position": "1795881600000-2"
}
```

El identificador de generación debe ser estable durante la continuidad normal del historial. No se debe cambiar por cada reinicio de un proceso si el almacenamiento conserva íntegramente su log.

### 6.2. Interfaces conceptuales

```python
from typing import Protocol


class CursorCodec(Protocol):
    def validate(self, channel: str, cursor: str) -> None: ...

    def compare(self, channel: str, left: str, right: str) -> int: ...
```

`compare()` solo es válido para posiciones del mismo dominio de orden. Una implementación no debe inventar una relación de orden total entre posiciones independientes. La validación sintáctica del codec no sustituye la verificación del historial real.

En el contrato del `EventStore`, evaluar:

- `latest_cursor(channel)` como capacidad obligatoria para ofrecer un inicio live sin pérdidas y fanout seguro;
- una operación de validación de recuperación que compruebe alcance, generación y retención;
- una operación de lectura que incorpore esa comprobación de forma coherente con el lote devuelto;
- políticas de retención e idempotencia explícitas, distinguiendo capacidades garantizadas, opcionales y específicas de cada backend.

Estas interfaces son propuestas. No deben incorporarse al API público sin revisar la compatibilidad, y no basta con añadir un codec si el fanout todavía utiliza comparaciones de IDs específicas de Redis.

### 6.3. Compatibilidad y migración

1. Tratar `ReplayEvent.id` y `last_event_id` como strings opacos en clientes nuevos. No convertirlos a `Number` de JavaScript.
2. Mantener la lectura de los cursores `ms-seq` existentes en Redis, memoria y PostgreSQL mientras continúe su historial y semántica documentados.
3. Preservar los sentinelas de inicio existentes o introducir su reemplazo con una estrategia de deprecación clara.
4. No prometer interoperabilidad de cursores entre Redis y PostgreSQL solo porque tengan el mismo formato.
5. Ante cambio de backend, restauración incompatible o nueva generación, exigir una resincronización o implementar una migración verificable que preserve la correspondencia de posiciones. Nunca reinterpretar silenciosamente un cursor antiguo.
6. Revisar `events.py`, `rail.py`, la integración FastAPI/fanout, la configuración, los stores, los ejemplos y el protocolo WebSocket antes de aprobar el cambio.

## 7. Hallazgos y plan de consolidación

Los hallazgos siguientes provienen de revisión estática de la versión 0.3.0. Se distinguen hechos observados, riesgos por reproducir y propuestas de diseño. Las prioridades son recomendadas, no decisiones aprobadas.

| ID | Prioridad | Hallazgo / recomendación | Criterio de cierre |
| --- | --- | --- | --- |
| RR-CUR-01 | P0 | PostgreSQL: `_events_after()` comprueba el evento más antiguo y lee el lote en sentencias independientes. Con retención concurrente y snapshots diferentes, podría omitir eventos sin error. | Reproducir el intercalado con una prueba determinista; corregir mediante snapshot coherente y verificar que se devuelve el lote completo o un error explícito. |
| RR-CUR-02 | P0 | Redis: revisar comprobación de retención separada de la lectura y su comportamiento con lotes parciales o vacíos. | Tests que fuerzan trimming entre validación y lectura y durante catch-up; ninguna omisión silenciosa dentro del contrato. |
| RR-CUR-03 | P0 | Definir formalmente orden, alcance, sentinelas, posición visible y transición replay/live. | Especificación aprobada y pruebas compartidas para las garantías comunes. |
| RR-CUR-04 | P1 | No existe identificación explícita de canal/generación en los cursores `ms-seq` actuales; revisar cursores futuros y recuperación tras reset. | Política documentada y tests para canal incorrecto, cursor futuro, historial vacío tras limpieza y generación incompatible, o limitación explícita para cursores legacy. |
| RR-CUR-05 | P1 | Las funciones de validación/comparación del core y varias opciones reflejan Redis. | Diseño de abstracción revisado antes de NATS/Kafka, sin romper clientes existentes. |
| RR-IDEM-01 | P1 | PostgreSQL: el código revisado filtra registros expirados de `replayrail_event_ids`, pero no muestra una limpieza periódica. | Política de limpieza, prueba de expiración y mantenimiento verificable; documentar el alcance temporal de deduplicación y su relación con la retención. |
| RR-PERF-01 | P2 | Bloqueo por canal en PostgreSQL y coste de fanout por proceso. | Benchmarks reproducibles con canal caliente, múltiples canales y diferentes tamaños de pool; no sacrificar corrección para optimizar. |
| RR-DOC-01 | P2 | La descripción del paquete todavía dice `powered by Redis Streams` a pesar de soportar PostgreSQL. | Alinear README, metadata y documentación; describir capacidades y límites por backend. |
| RR-TX-01 | P2 | Evaluar publicación dentro de una transacción PostgreSQL gestionada por la aplicación. | Diseño independiente, pruebas de commit/rollback, orden de visibilidad y concurrencia; mantener el Outbox externo como opción general. |

### 7.1. Reproducción del riesgo principal

```text
Estado inicial: cursor 103; historial conservado 103, 104, 105, 106, 107.

Lector A: consulta la posición más antigua → 103 (acepta el cursor).
Escritor B: publica y aplica retención → elimina 103 y 104; COMMIT.
Lector A: recupera eventos posteriores a 103 → 105, 106, ...
Resultado incorrecto: 104 queda omitido y el lector cree que el replay fue completo.
```

Los números simplifican los cursores reales. Este escenario es un riesgo deducido del código, no una ejecución observada. Se recomienda coordinar los pasos mediante barreras, eventos o transacciones controladas en las pruebas, en lugar de confiar solamente en `sleep()` y carreras probabilísticas.

## 8. Cursor Contract Tests

Ampliar `tests/test_store_contract.py` con pruebas de comportamiento observables que se ejecuten en todos los stores compatibles. Las pruebas que requieran operaciones específicas (por ejemplo, matar un listener PostgreSQL o cambiar la asignación de una partición Kafka) deben permanecer en sus suites particulares.

### 8.1. Checklist de aceptación común

- [ ] Publicaciones concurrentes: orden por canal, sin omisiones ni IDs duplicados de posición.
- [ ] Lecturas por lotes: `after` exclusivo, respeto del límite, cursor final correcto y sin saltos indebidos entre lotes.
- [ ] `latest_cursor()` coherente con el historial visible; nunca devuelve una posición reservada no confirmada.
- [ ] Inicio earliest y latest; resolución única de `$` y comportamiento documentado de `0-0`.
- [ ] Publicaciones concurrentes durante replay, en el punto de corte y durante la transición a live.
- [ ] `replay_complete` después de los eventos históricos y antes de los posteriores al punto de corte.
- [ ] Retención entre validación y lectura, y entre lotes sucesivos.
- [ ] Retención con lote parcial, lote vacío e historial totalmente eliminado.
- [ ] Cursor anterior a la ventana, cursor en el último evento y cursor futuro.
- [ ] Saltos legítimos en las posiciones; no confundirlos con pérdida de eventos.
- [ ] Rechazo controlado de cursores malformados, excesivamente grandes o fuera del rango del backend.
- [ ] Cursores de otros canales, namespaces y generaciones: rechazo/resync o limitación legacy documentada.
- [ ] Desconexión y reconexión desde el último evento procesado, no el último enviado.
- [ ] Consumidor lento, `4429` y catch-up; expiración durante recuperación con `4410`.
- [ ] Reinicio, desconexión del backend y recuperación con el mismo historial; invalidación cuando se pierde la continuidad.
- [ ] Reintentos de publicación con `event_id` estable: verificar deduplicación, conflictos y límites declarados del backend.
- [ ] Compatibilidad con cursores de la versión anterior en los backends que los admiten.

### 8.2. Casos específicos

| Backend | Pruebas adicionales |
| --- | --- |
| Memory | Reinicio de la instancia, avance de reloj y cambios de historial; no presentar memoria como persistencia duradera. |
| Redis | `XREAD` con `$`, trimming concurrente y recreación de key; límites de detección tras failover y restauración; TTL de idempotencia. |
| PostgreSQL | Commit concurrente, rollback después de asignar cursor, reloj hacia atrás, aislamiento de lectura, listener perdido, pool insuficiente y expiración/limpieza de idempotencia. |
| JetStream | Secuencia de stream frente a consumer; subjects intercalados; retención filtrada; recreación del stream; duplicados y límites de ACK. |
| Kafka/Redpanda | Conversión último offset/próximo offset; registros abortados y `read_committed`; huecos por filtrado; cambio de particiones, retención, topic recreado y truncamiento. |

Una prueba debe fallar si se elimina la protección que pretende verificar. Mantener la práctica de mutation testing puntual que ya aparece en los commits del proyecto. Las pruebas bajo concurrencia y fallos deben utilizar servicios reales además del store de memoria.

## 9. Orden de implementación recomendado

### Fase A — Consolidación de 0.3.x

- Resolver RR-CUR-01 y RR-CUR-02 mediante pruebas de regresión y el diseño elegido de lectura coherente.
- Formalizar RR-CUR-03; revisar recuperación live, expiración y fanout.
- Añadir limpieza o una política operativa explícita para RR-IDEM-01.
- Actualizar la descripción y las limitaciones de los backends. No aumentar el alcance funcional hasta cerrar los riesgos P0.

### Fase B — Contrato backend-neutral

- Diseñar RR-CUR-04 y RR-CUR-05: dominio de orden, generación, validación, compatibilidad de cursores y garantías/capacidades.
- Ampliar la suite compartida, revisar todas las comparaciones `stream_id_*` del core y probar la transición con clientes existentes.
- Aprobar un documento de diseño antes de modificar el API público.

### Fase C — NATS JetStream

- Prototipar la relación canal → subject → stream y el cursor basado en stream sequence.
- Validar replay filtrado, retención, suscripciones independientes y deduplicación.
- Aceptar el nuevo backend solo si satisface las garantías comunes o documenta explícitamente las capacidades opcionales y sus límites.

### Fase D — Kafka / Redpanda

- Definir el mapeo estable de canales a particiones y el significado de los offsets antes de implementar.
- Validar límites visibles, lectura confirmada, filtrado, retención y continuidad durante cambios de infraestructura.
- Evitar cursores compuestos hasta que exista una necesidad concreta de distribuir un canal entre particiones y un contrato que permita hacerlo.

Las fases son una propuesta de dependencias técnicas, no un calendario ni una decisión de release. Las métricas, el frontend client y la evaluación de la transacción compartida pueden avanzar según el roadmap, sin debilitar las garantías del cursor.

## 10. Fuentes y archivos relevantes

Referencias fijadas al commit 0.3.0 para permitir una revisión reproducible:

- [CHANGELOG.md](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/CHANGELOG.md)
- [ROADMAP.md](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/ROADMAP.md)
- [Diseño de PostgreSQL](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/docs/design/postgresql.md)
- [PostgresEventStore](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/src/replayrail/stores/postgres.py)
- [Store Contract Tests](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/tests/test_store_contract.py)
- [PostgreSQL Tests](https://github.com/dopelDev/ReplayRail/blob/1cfe2bdc7d96f1c131619492f642dbe4e6b7ce4e/tests/test_postgres_store.py)

Archivos del core y del backend Redis revisados durante las consultas anteriores (en `main` en aquel momento):

- [events.py](https://github.com/dopelDev/ReplayRail/blob/main/src/replayrail/events.py)
- [rail.py](https://github.com/dopelDev/ReplayRail/blob/main/src/replayrail/rail.py)
- [store.py](https://github.com/dopelDev/ReplayRail/blob/main/src/replayrail/store.py)
- [config.py](https://github.com/dopelDev/ReplayRail/blob/main/src/replayrail/config.py)
- [RedisStreamStore](https://github.com/dopelDev/ReplayRail/blob/main/src/replayrail/stores/redis.py)
- [Reliable publishing](https://github.com/dopelDev/ReplayRail/blob/main/docs/reliable-publishing.md)
- [Redis idempotency](https://github.com/dopelDev/ReplayRail/blob/main/docs/idempotency.md)

## 11. Principio de diseño propuesto

> ReplayRail debe considerar el cursor como un contrato de recuperación y continuidad del historial. Cada backend debe adaptar sus posiciones nativas a las garantías de orden, alcance, visibilidad y retención de ese contrato. La portabilidad de la API no implica portabilidad de posiciones ni identidad de todas las garantías de infraestructura. Ante una recuperación que no pueda garantizarse, el sistema debe fallar de forma explícita y permitir una resincronización controlada.

Este documento no modifica el repositorio, no incluye un parche y no certifica el comportamiento de los backends futuros. Los riesgos detectados por lectura estática requieren reproducción y los diseños propuestos requieren aprobación antes de implementarse.
