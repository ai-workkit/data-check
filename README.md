# data-check

Flink 작업을 옛 savepoint로 되감기 전에 Iceberg 표에 중복이 생기는지 진단하는 명령줄 도구

- 표에 이미 든 데이터와 savepoint를 견줘 먼저 할 일과 되돌릴 스냅샷을 알려 줌(`rewind`)
- 작업은 RUNNING인데 표에 새 커밋이 없을 때 까닭을 가름(`stall`)
- 파이프라인 코드를 바꾸기 전후의 표를 행 단위로 비교함(`compare`)
- 읽기만 함. 표, Kafka, Flink를 바꾸지 않음

## 구조와 기술

<!-- archdeck:figure -->
<a href="README-diagrams/data-check-tech.svg#gh-light-mode-only"><img alt="data-check의 구조와 기술" src="README-diagrams/data-check-tech.svg"></a><a href="README-diagrams/data-check-tech.dark.svg#gh-dark-mode-only" style="display:none"><img alt="data-check의 구조와 기술" src="README-diagrams/data-check-tech.dark.svg"></a>

<details><summary>dg</summary>

```dg
fig data-check-tech "data-check의 구조와 기술" box=row
cols left tool right
rows a b c d
node sp      "savepoint"          "_metadata 파일"             icon=file     col=left  row=a
node kafka   "Kafka 토픽"         "confluent-kafka"            icon=topic    col=left  row=b
node flink   "Flink 작업"         "Flink REST API"             icon=pipeline col=left  row=c
node files   "테이블 데이터"      "Iceberg, Postgres, Parquet" icon=storage  col=left  row=d
node rewind  "되감기 진단"        "Python"                     icon=quality  col=tool  row=a
node stall   "멈춤 진단"          "Python"                     icon=alarm    col=tool  row=c
node compare "테이블 비교"        "DuckDB"                     icon=server   col=tool  row=d
node meta    "Iceberg 메타데이터" "pyiceberg"                  icon=contract col=right row=b
sp -> rewind "파일" k=rule
kafka -> rewind "Kafka" k=rule
kafka -> stall "Kafka" k=rule
flink -> stall "HTTP" k=rule
files -> compare "SQL" k=rule
meta -> rewind "카탈로그" k=rule
meta -> stall k=rule
meta -> compare k=rule
legend line rule "읽기"
```

</details>
<!-- /archdeck:figure -->

- 결과는 종료 코드와 Markdown으로 나오고, `--json`을 주면 JSON 파일로도 남음

| 무엇 | 기술 | 쓰는 곳 |
|---|---|---|
| 언어 | Python 3.12 이상, `argparse` | `src/data_check/` |
| Iceberg 메타데이터 | pyiceberg | `sources.py`, `rewind.py`, `stall.py` |
| 테이블 데이터와 비교 | DuckDB와 `iceberg`, `postgres`, `httpfs`, `aws` 확장 | `sources.py`, `compare.py` |
| Kafka 위치 | confluent-kafka(선택 설치) | `kafka.py` |
| Flink 상태 | Flink REST API, savepoint의 `_metadata`를 직접 읽음 | `flink.py` |
| 패키지 | uv, hatchling | `pyproject.toml`, `uv.lock` |
| 검사 | ruff, mypy, pytest. E2E는 Docker Compose로 띄운 Kafka, Flink, Iceberg REST 카탈로그 | `tests/`, `e2e/` |

## 쓰는 때

| 상황 | 명령 |
|---|---|
| 잘못된 배포를 되돌리려고 옛 savepoint에서 다시 시작하려 함 | `rewind`로 먼저 진단 |
| checkpoint는 성공하는데 Iceberg 표에 새 커밋이 없음 | `stall`로 까닭을 확인 |
| Flink SQL을 고쳤고 같은 입력에서 결과가 같은지 보고 싶음 | `compare`로 예전 결과 표와 새 결과 표를 비교 |
| DB를 다른 서버로 넘긴 뒤 Iceberg 복사본에 빠진 변경이 있는지 의심됨 | `compare`로 Postgres와 Iceberg를 비교 |

## 설치

Python 3.12 이상과 [uv](https://docs.astral.sh/uv/)가 필요함

```bash
uv tool install "ai-workkit-data-check[kafka] @ git+https://github.com/ai-workkit/data-check"
```

- 처음 읽을 때 DuckDB가 `iceberg`, `postgres`, `httpfs` 확장을 내려받음. S3를 읽는데 pyiceberg 설정에 `s3.access-key-id`가 없으면 `aws` 확장도 받음. 인터넷이 막힌 곳에서는 미리 설치해 둬야 함
- Iceberg 카탈로그는 [pyiceberg 설정](https://py.iceberg.apache.org/configuration/)(`~/.pyiceberg.yaml`이나 `PYICEBERG_CATALOG__...` 환경 변수)에서 읽음

## 되감기 진단

```bash
data-check rewind \
  --table lake.shop.orders \
  --savepoint /savepoints/savepoint-ab12cd-34ef \
  --savepoint-time 2026-01-02T03:04:05+09:00 \
  --kafka-offsets offsets.json --kafka-bootstrap kafka:9092
```

- `offsets.json`은 savepoint에 적힌 위치: `{"orders": {"0": 1200, "1": 1187}}`. Flink의 [State Processor API](https://nightlies.apache.org/flink/flink-docs-stable/docs/libs/state_processor_api/)로 뽑음
- `--savepoint-time`은 savepoint를 시작한 시각. 작업을 상태 없이 새로 시작하면 체크포인트 번호가 1부터 다시 시작돼 번호만으로는 앞뒤를 틀릴 수 있음. 표에 savepoint 번호로 쓴 커밋이 없으면 꼭 필요함
- 상태 없이 새로 시작한 다른 작업도 같은 번호를 커밋할 수 있어, savepoint 번호의 커밋은 savepoint를 만든 작업이 썼는지 확인함. job id는 Flink의 폴더 이름(`savepoint-<job id 앞 6자리>-…`, 남겨 둔 checkpoint는 `<job id>/chk-N`. 앞 6자리가 `000000`이나 `ffffff`면 여러 작업이 겹칠 수 있어 쓰지 않음)과 savepoint가 품은 같은 번호의 manifest에서 읽음. 폴더 이름을 바꿨거나 `--checkpoint-id`만 주면 `--job-id`가 필요하고, 모르면 판정 불가
- job id를 고정한 배포는 작업이 달라도 job id가 같아 이 확인으로 가르지 못함
- 앞 번호의 커밋은 savepoint 시작보다 늦게 표에 들어갈 수 있음. savepoint가 그 번호의 manifest를 커밋 대기로 품었으면 되감기 전의 데이터로 봄. 품지 않았으면 가릴 근거가 없어 판정 불가(savepoint를 시작할 때 커밋이 이미 진행 중이었던 경우, `--checkpoint-id`만 준 경우)
- 인증이 필요한 Kafka는 librdkafka 설정을 JSON 파일에 적어 `--kafka-config`로 줌
- Kafka를 확인하지 않으려면 `--skip-kafka`를 적음. 확인하지 않았다는 사실이 결과에 남음
- savepoint가 S3에 있으면 `_metadata` 파일만 내려받거나 `--checkpoint-id`로 번호를 적음. 내려받으면 폴더 이름이 달라질 수 있고 `--checkpoint-id`에는 폴더가 없으므로, 둘 다 `--job-id`가 필요함

| 결과 | 뜻 |
|---|---|
| 그대로 되돌려도 됨 | 이 작업이 savepoint보다 뒤에 쓴 커밋이 없고, 다른 작업이 뒤에 쓴 커밋도 없거나 무관하다고 확인함 |
| 표부터 되돌려야 함 | 뒤에 쓴 커밋이 있음. 되돌릴 스냅샷 번호와 순서를 알려 줌 |
| 판정 불가 | 번호와 시각이 어긋나거나, savepoint 번호의 커밋을 쓴 작업이 savepoint를 만든 작업인지 확인하지 못하거나, 표에 savepoint 번호로 쓴 커밋이 없는데 savepoint 파일을 주지 않았거나 savepoint의 sink 상태를 다 읽지 못했거나, savepoint 뒤에 다른 작업이 쓴 커밋이 남음. 무관한 작업이면 `--independent-writers`를 줌 |
| 되돌리면 안 됨 | 되돌릴 스냅샷이 없거나, 다른 작업이 쓴 커밋이 함께 사라지거나, Kafka 데이터가 이미 지워지거나, savepoint가 품은 커밋 대기 파일이 이미 지워짐 |

### 표를 그대로 두고 되돌리면 생기는 일

Flink 2.1.3과 Iceberg 1.12.0에서 잰 결과. 100행을 쓰고 savepoint를 만든 뒤 100행을 더 쓰고, savepoint에서 다시 시작해 20행을 더 씀. 맞는 결과는 220행

| sink | 되돌린 방법 | 지난 체크포인트 번호를 넘기 전 | 마지막 |
|---|---|---|---|
| `FlinkSink`(기본) | savepoint만 | 200행에서 멈춤 | 320행. 100행 중복 |
| `IcebergSink`(`use-v2-sink`) | savepoint만 | 320행 | 320행. 100행 중복 |
| 둘 다 | 알려 준 스냅샷으로 표를 되돌린 뒤 savepoint | 해당 없음 | 220행 |

- 작업을 멈추지 않고 만든 savepoint는 아직 커밋되지 않은 데이터를 품을 수 있음
  - `FlinkSink`: 다음 체크포인트가 그 데이터를 함께 커밋하고 임시 파일을 지움. 표까지 되돌리면 다시 시작한 작업이 그 파일을 찾지 못해 시작하지 못함. `rewind`가 `_metadata`에서 이 경우를 찾아 막음
  - `IcebergSink`: savepoint 번호의 커밋이 표에 따로 남아 되돌릴 수 있음. 220행으로 맞음
- 커밋을 기다리던 파일은 `_metadata`에 압축하지 않고 든 상태에서만 찾음. 표에 savepoint 번호로 쓴 커밋이 없는데 sink 상태가 아래와 같으면 있었는지 알 수 없어 판정 불가. 작업을 멈추며 만든 savepoint나 다른 savepoint를 씀
  - 압축돼 있음: `execution.checkpointing.snapshot-compression`을 켠 작업
  - `_metadata` 밖의 파일에 있음: 상태가 `execution.checkpointing.data-inline-threshold`(기본 20KB)보다 큼
  - 아는 꼴이 아니거나 savepoint에 Iceberg sink의 상태가 없음. `--savepoint`를 잘못 적었을 때도 여기에 들어감
- [apache/iceberg#10892](https://github.com/apache/iceberg/issues/10892)는 이 경우를 데이터 유실로 적음. 위 조건에서는 유실 없이 중복만 나왔음
- 측정은 CI가 PR마다 다시 돌림([`e2e/run.py`](e2e/run.py))
- 되돌린 뒤 표가 멈춰 보이면 [커밋이 멈춘 상태 진단](#커밋이-멈춘-상태-진단)

## 커밋이 멈춘 상태 진단

```bash
data-check stall \
  --table lake.shop.orders \
  --flink-url http://jobmanager:8081 --job-id 0123456789abcdef0123456789abcdef \
  --kafka-topic orders --kafka-bootstrap kafka:9092
```

- Iceberg 1.12.0의 `FlinkSink`와 `IcebergSink`는 새 데이터가 없어도 checkpoint 10개마다(표 속성 `flink.max-continuous-empty-commits`) 빈 커밋을 남김. 그보다 오래 커밋이 없으면 입력이 없어서 조용한 것과 구분됨
- REST에 도는 작업이 하나면 `--job-id`를 생략함. 인증 헤더가 필요하면 `{"Authorization": "Bearer ..."}` 꼴의 JSON 파일을 `--flink-headers`로 줌
- 입력은 `--kafka-topic`(마지막 데이터 커밋부터 마지막 성공 checkpoint 직전까지의 시각을 가진 레코드가 있는지)이나 `--kafka-offsets`(표에 반영된 것으로 아는 위치 뒤에 레코드가 있는지)로 확인함. `--skip-kafka`면 조용한 작업은 판정 불가
- 작업 그래프에 `네임스페이스.표`가 보이지 않으면(`uidSuffix`를 쓴 `IcebergSink` 등) 막힘으로 판정하지 않음. 이 표에 쓰는 것이 확실하면 `--writes-table`
- REST를 못 쓰면 `--checkpoint-id 마지막_성공_번호 --restored-checkpoint-id 이어받은_번호`(상태 없이 시작했으면 0). 작업 상태, checkpoint 실패, 커미터 예외는 확인하지 못함

| 결과 | 종료 코드 | 조건 |
|---|---|---|
| 커밋 중 | 0 | 이번 실행의 마지막 커밋에 데이터가 있고 그 뒤 checkpoint가 12개를 넘지 않음. 그 뒤 checkpoint가 2개 이상이면 입력도 없어야 함. 토픽이나 offset을 주지 않았으면 입력을 확인하지 않았다고 근거에 적음 |
| 입력이 없어 조용함 | 0 | 빈 커밋이 이어지고, 마지막 데이터 커밋부터 마지막 성공 checkpoint 직전까지의 입력이 Kafka에 없음 |
| 커밋이 막힘 | 1 | 아래 다섯 원인 중 하나 |
| 판정 불가 | 2 | 입력은 있는데 새 데이터 커밋이 없음, 마지막 성공 checkpoint 뒤 실패나 재시작이 한 번, 원인을 가르지 못함 |

| 원인 | 근거 | 할 일 |
|---|---|---|
| 작업의 checkpoint 번호가 표에 적힌 번호보다 뒤 | checkpoint가 12개(빈 커밋 간격 10과 여유 2) 넘게 끝났는데 커밋이 없고 표의 번호가 앞섬 | sink마다 다름. 아래 표 |
| 커미터가 실패를 되풀이함 | 마지막 커밋 뒤 예외 기록의 stack trace에 Iceberg 커미터가 두 번 이상(작업이 다시 시작하는 중이면 한 번) | 카탈로그, 저장소, 표 설정 확인 |
| checkpoint를 켜지 않음 | REST의 checkpoint 간격이 꺼짐 값(`Long.MAX_VALUE`)이거나 설정이 없음 | 간격을 주고 다시 시작 |
| 작업이 실패와 재시작을 되풀이함 | 마지막 성공 checkpoint 뒤 예외 기록이 두 번 이상이고, 마지막 성공이 간격과 최소 pause 중 긴 것의 2배보다 오래됨 | 예외 기록의 까닭을 고침 |
| checkpoint가 끝나지 않음 | 「간격의 3배」와 「간격과 최소 pause 중 긴 것 + timeout」 중 긴 시간 동안 끝난 checkpoint가 없음(pause를 읽지 못하면 간격의 3배와 timeout 중 긴 시간) | checkpoint 실패 까닭 확인 |

번호가 뒤처졌을 때(Flink 2.1.3과 Iceberg 1.12.0에서 잰 결과)

| sink | 이렇게 되는 경우 | 막힌 동안의 데이터 |
|---|---|---|
| `FlinkSink` | 옛 savepoint에서 다시 시작함 | 미뤘다가 번호를 넘기면 함께 커밋. 되감은 것이면 중복 |
| `IcebergSink` | job id를 고정한 배포를 상태 없이 다시 시작함 | 버려짐. 번호를 넘긴 뒤에도 표에 없음 |

- `IcebergSink`의 유실은 [apache/iceberg#18098](https://github.com/apache/iceberg/issues/18098). [#18123](https://github.com/apache/iceberg/pull/18123)에서 고쳤고 1.12.0에는 들어 있지 않음
- 되감기에서 멈추는 경우는 [apache/iceberg#10892](https://github.com/apache/iceberg/issues/10892)

잘못 판정할 수 있는 경우

- 같은 operator id로 같은 표에 쓰는 작업이 둘이면 다른 작업의 번호를 원인으로 붙일 수 있음
- 표 속성의 빈 커밋 간격을 작업이 뜬 뒤에 바꿨으면 작업이 쓰는 값과 어긋남
- 커밋이 두 번 넘게 실패한 뒤 회복한 작업은 다음 커밋(입력이 없으면 최대 checkpoint 10개 뒤)이 생기기 전까지 「커밋이 막힘」으로 나옴. 잠시 뒤 다시 돌려 확인
- 두 번 실패한 뒤 막 회복한 작업은 다음 checkpoint가 성공하기 전까지 `restart_loop`로 나올 수 있음
- 조건에 걸려 모두 버려지는 입력, watermark가 멈춘 window, 읽지 않는 source는 서로 가리지 못해 판정 불가
- window가 checkpoint 간격보다 길어 입력이 쌓이는 동안에도 판정 불가
- 표 여러 개에 쓰는 작업에서는 다른 표의 커미터 예외를 이 표의 것으로 볼 수 있음
- 입력 확인은 레코드 시각을 씀. 생산자의 시계가 어긋났거나 과거 시각을 넣는 토픽에서는 「입력 없음」이 틀릴 수 있음
- 마지막 데이터 커밋 직후(checkpoint 간격과 5초 안)에 들어와 버려진 입력은 세지 않음
- `DynamicIcebergSink`는 대상이 아님. `--writes-table`을 주지 않음

## 표 비교

```bash
data-check compare \
  --left  iceberg:lake.shop.orders_old \
  --right iceberg:lake.shop.orders_new \
  --key order_id --ignore loaded_at --tolerance amount=0.01 \
  --markdown result.md --json result.json
```

읽을 수 있는 표

| 종류 | 적는 법 |
|---|---|
| Iceberg | `iceberg:카탈로그.네임스페이스.표`. 뒤에 `@스냅샷번호`, `@태그`, `@브랜치`를 붙일 수 있음 |
| Postgres | `postgres:환경변수이름/스키마.표`. 접속 주소는 그 환경 변수에 둠 |
| Parquet | `parquet:경로` |

- 빠진 키, 더 생긴 키, 행 수가 다른 키(중복), 값이 다른 키를 따로 셈
- 결과에는 키만 보임. 달라진 값까지 보려면 `--show-values`를 줌
- 아직 도착하지 않은 행이 있을 수 있으면 `--lag-column updated_at --lag 10m`을 줌. 최근 10분 안에 바뀐 행의 차이는 실패 대신 판정 불가로 셈
- Postgres의 자릿수 없는 `numeric`은 읽을 때 값이 깎여 비교를 멈춤. 허용 오차를 주거나 자릿수를 정한 뷰를 비교함
- JSON은 글자 그대로, MAP은 항목 순서까지 비교함. 뜻은 같고 표기만 달라도 차이로 셈
- 숫자 형이 달라 값이 깎일 수 있으면 비교를 멈춤. `--tolerance`를 준 열만 오차를 두고 비교함

Flink 코드 변경을 확인하는 순서

1. 같은 Kafka 구간을 읽도록 끝 위치를 고정함(`scan.bounded.mode = specific-offsets`)
2. 예전 코드와 새 코드를 서로 다른 표에 씀
3. 두 표를 `compare`로 비교함

[`e2e/run.py`](e2e/run.py)의 `replay`가 이 순서를 그대로 돌림

같은 이벤트가 두 번 와도 결과가 같은지 확인하는 순서

먼저 눈으로 봄. 싱크에 PK가 없거나 `COUNT`, `SUM` 앞에 중복 제거가 없으면 두 번 배달에 결과가 달라짐

1. 소스 표 이름을 `rides_raw`로 바꾸고, 시작과 끝을 고정한 구간(`specific-offsets`)과 시험용 group id를 씀
2. 처리 코드가 읽던 이름은 뷰로 만듦. 한 번 흘릴 때와 두 번 흘릴 때만 다름

```sql
-- 한 번
CREATE TEMPORARY VIEW rides AS SELECT * FROM rides_raw;
-- 두 번
CREATE TEMPORARY VIEW rides AS SELECT * FROM rides_raw UNION ALL SELECT * FROM rides_raw;
```

   중복 제거를 거치는 코드라면 소스 표에 처리 시각 열을 두고, 그 순서로 첫 행을 남김

```sql
-- rides_raw의 열에 더함
proc AS PROCTIME()

CREATE TEMPORARY VIEW first_rides AS
SELECT ride_id, zone, fare, event_time FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY ride_id ORDER BY proc ASC) AS rn FROM rides
) WHERE rn = 1;
```

   먼저 도착한 행이 남음

3. 시험 표 `once`, `again`(한 번씩 따로), `twice`(두 번)에 씀. 실행 전에 모든 `INSERT` 대상이 시험 표인지 확인함
4. 대조군으로 PK 없는 추가 전용 표에도 한 번과 두 번을 씀
5. `compare`로 아래 순서대로 판정함. 시간 창 집계 표라면 `data-check compare --left iceberg:lake.test.once --right iceberg:lake.test.twice --key zone --key window_start`

| 비교 | 결과 | 판정 |
|---|---|---|
| 아무 비교 | 종료 코드 2 | 판정 불가 |
| 대조군 한 번과 두 번 | 1이 아님 | 판정 불가. 두 번 배달이 만들어지지 않음 |
| `once`와 `again` | 다름 | 판정 불가. 실행마다 달라지는 열(적재 시각 등)은 `--ignore`로 뺌 |
| `once`와 `twice` | 다름 | 실패 |
| `once`와 `twice` | 같음 | 통과 |

통과가 뜻하지 않는 것

- offset으로 중복을 거르는 작업은 거짓으로 통과함. 두 번째 배달의 offset이 첫 번째와 같음
- 상태 TTL이 지난 뒤에 오는 중복과, 재시작 때 싱크가 다시 쓰는 중복은 시험하지 못함
- `upsert-kafka`와 CDC 소스는 대상이 아님
- 같은 `ride_id`에 내용이 다른 이벤트가 있으면 먼저 도착한 행이 남으므로, 도착 순서에 따라 결과가 달라짐

[`e2e/run.py`](e2e/run.py)의 `redelivery`가 중복 제거가 없는 시간 창 집계는 실패하고 `ROW_NUMBER() ... rn = 1`로 거른 집계는 통과하는 것을 돌림

## 종료 코드

| 코드 | 뜻 |
|---|---|
| 0 | 그대로 되돌려도 됨, 커밋 중, 입력이 없어 조용함, 비교 통과 |
| 1 | 표부터 되돌려야 함, 되돌리면 안 됨, 커밋이 막힘, 차이를 찾음 |
| 2 | 확인하지 못함. 접속 실패, 0행 비교, 같은 시점끼리의 비교, 결과 파일 쓰기 실패, 잘못 적은 명령도 여기에 들어감 |

## 확인한 것과 못 한 것

- 확인함: Kafka 4.3, Flink 2.1, Iceberg REST 카탈로그, S3 호환 저장소, equality delete가 있는 표, 로컬 Postgres
- 확인하지 못함: AWS Glue 카탈로그와 실제 S3, Google Cloud Storage와 Azure(읽지 않음), 수억 행 규모의 표, DB 전환을 실제로 일으킨 상황, 다른 Flink·Iceberg 판, 압축(compact) 토픽에서 중간에 지워진 레코드
- 압축했거나 밖의 파일에 있는 상태의 판정은 단위 시험과 E2E가 확인함. E2E는 [`e2e/run.py`](e2e/run.py)의 `unread`가 Flink 2.1.3의 두 sink로 savepoint를 만들어 돌림
- `stall`의 판정은 E2E가 Flink 2.1.3과 Iceberg 1.12.0에서 재현함. `--checkpoint-id`만 쓰는 방식은 단위 시험만 함
- `stall`에서 확인하지 못함: 인증이 있는 Flink REST, HA와 application 모드의 실제 배포, checkpoint 간격이 긴 작업, 병렬도가 높은 작업, 다른 Flink·Iceberg 판
- 두 표를 임시 파일에 통째로 옮겨 담아 비교함. 큰 표는 `--where`로 구간을 나누고 `--memory-limit`을 줌. 쓰는 양은 아래 표

### `compare`가 쓰는 자원

1천만 행(다섯 열, 두 Parquet 파일을 합쳐 934MiB)에서 잰 값. 2027-01-03, Apple M3 Pro 노트북(메모리 18GB, 다른 작업이 돌고 있었음), DuckDB 2.0.1, 세 번씩

| `--memory-limit` | 시간 | 최대 메모리 | 최대 임시 디스크 |
|---|---|---|---|
| 2GB | 4.6~5.0초 | 2.1~2.2GiB | 590~605MiB |
| 1GB | 4.2~4.7초 | 1.4~1.5GiB | 1.4GiB |
| 512MB | 6.9~8.0초 | 1.0GiB | 2.2~2.3GiB |

- 상한을 넘으면 디스크로 넘어가 끝나고, 찾은 차이는 세 상한에서 같음
- 상한은 DuckDB의 버퍼에만 걸림. 프로세스는 그보다 0.3~0.6GiB를 더 씀. 컨테이너의 메모리는 그만큼 넉넉히 잡음
- 임시 파일은 `TMPDIR`에 둠. 상한을 낮출수록 디스크를 더 쓰며 입력 파일의 두 배를 넘을 수 있음
- 상한이 너무 낮거나 디스크가 모자라면 통과나 실패로 답하지 않고 종료 코드 2로 끝남
- 1억 행과 실제 S3, Glue에서는 재지 않음. 열이 많거나 같은 키가 여러 행인 표는 더 쓸 수 있음
- 다시 재기: `uv run python e2e/measure.py --memory-limit 2GB --memory-limit 1GB --memory-limit 512MB`. Docker는 필요 없고 디스크 3.5GB를 씀
