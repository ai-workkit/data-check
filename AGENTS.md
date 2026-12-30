# 작업 규칙

- 언어: 이 저장소는 Python이다. 표 정보는 pyiceberg, 데이터는 DuckDB로 읽는다. pyiceberg는 Flink upsert 표의 equality delete를 읽지 못한다.
- 표, Kafka, Flink에 쓰지 않는다. 되돌리기는 순서와 명령을 알려 주는 데까지만 한다. 시험과 `e2e/`만 예외다.
- 확인하지 못한 것은 통과로 보고하지 않는다. `undecidable`(종료 코드 2)로 남긴다. 비교한 행이 0개인 경우와 도구가 멈춘 경우도 같다.
- 판정은 규칙 코드가 한다. 모델에 맡기지 않는다.
- 값 손실이 있는 형 변환을 조용히 하지 않는다. 사용자가 허용 오차를 적은 열만 부동소수로 비교한다.
- 접속 주소와 비밀값은 환경 변수나 pyiceberg 설정에서 읽고 결과와 오류 글에 내보내지 않는다. 행의 값은 `--show-values`를 줄 때만 보인다.
- Flink와 Iceberg의 동작은 `e2e/run.py`로 잰 것만 사실로 적는다. 판을 올리면 다시 잰다.
- 검증 순서: `uv run ruff format --check` → `uv run ruff check` → `uv run mypy` → `uv run pytest` → `sh e2e/up.sh && uv run python e2e/run.py`
- 이슈와 PR은 개조식으로 쓴다. 커밋과 PR에 이슈 번호를 넣는다.
