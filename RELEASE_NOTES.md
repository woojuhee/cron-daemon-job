# v0.7.0

probe 트리거를 추가하고, 조정 실패 시 재시도가 없던 문제를 고친 버전입니다.

## Added

- `spec.probes[]`: operator 가 스케줄대로 probe Job 을 띄우고, 성공한 probe 의 종료 메시지가 비어 있지 않으면 `CronDaemonRun`(`trigger.type: Probe`) 생성. 상세는 README 의 "Probe trigger"
- `status.probes.<이름>`: `lastJob`, `lastResult`(Fired / NotFired / Failed), `lastRunName`, `lastReason`, `lastFiredAt`, `lastCheckedAt`
- RBAC: `pods` get/list (probe 종료 메시지 조회)
- `RETRY_INTERVAL` (기본 15s)

## Fixed

- 조정 중 오류가 나면 다음 이벤트나 `RESYNC_INTERVAL`(10분)까지 재시도하지 않던 문제. CRD 등록 직후 `429 storage is (re)initializing` 에 걸리면 수동 Run 이 10분간 잡히지 않았음. 이제 오류가 난 조정은 `RETRY_INTERVAL` 뒤 다시 수행

## Notes

- CRD 를 갱신한 직후 기동한 operator 가 첫 조회에서 `429 storage is (re)initializing` 을 한 번 기록할 수 있음. API 서버가 해당 리소스 저장소를 다시 초기화하는 1초 남짓의 구간이며, `RETRY_INTERVAL` 뒤 재시도로 복구됨
- probe 는 `spec.probes` 유무로 켜고 끔. 이미지 변경 불필요 (README "Probe 켜기·끄기")

## Upgrade

v0.6.0 에서: CRD(`crondaemonjobs`)·RBAC 재적용 → operator 이미지 교체. 기존 `CronDaemonJob` 은 그대로 동작하며 `spec.probes` 는 필요한 정의에만 추가.

# v0.6.0

API 그룹 이름을 `crondaemonjob.io` 로 변경한 버전입니다. 동작 변경은 없습니다.

## Changed

- API 그룹: `crondaemonjob.io` (`crondaemonjobs.crondaemonjob.io`, `crondaemonruns.crondaemonjob.io`)
- 라벨·어노테이션 접두사: `crondaemonjob.io/`
- Go 모듈 경로: `github.com/woojuhee/cron-daemon-job`

## Upgrade

그룹 이름이 달라 기존 CRD 를 제자리에서 바꿀 수 없음. 새 CRD·RBAC 적용 → operator 이미지 교체 → 새 그룹으로 `CronDaemonJob` 재생성 → 이전 그룹의 리소스·CRD 삭제 순서로 진행.

# v0.5.0

주기적 전체 조회를 없애고 변경이 있을 때만 조정하도록 바꾼 버전입니다. 실행 이력 보존 개수도 추가했습니다.

## Changed

- 조정 방식: `POLL_INTERVAL`(20초)마다 전체 목록 조회 → **watch 이벤트 기반**
  - CronDaemonJob, CronDaemonRun, operator 가 만든 Job(`crondaemonjob.io/name` 라벨) 3개 스트림
  - 스케줄은 매 분 경계에 캐시된 정의로만 계산, 실행할 때가 됐을 때만 API 호출
  - `RESYNC_INTERVAL`(기본 10m)마다 전체 재조회 — 놓친 이벤트 대비
  - `RECONCILE_MODE=poll` 로 이전 방식 유지 가능 (`POLL_INTERVAL` 사용)
- Worker 종료 → Completion 생성, Completion 종료 → Run 완료 표시가 최대 20초 지연에서 약 1초로 단축

## Added

- `spec.runHistoryLimit` (기본 10, 0 이면 전부 보존): 정의별로 끝난 CronDaemonRun 을 최신 N개만 남기고 삭제. Job 은 Run 소유라 함께 정리됨. 진행 중인 Run 은 대상 아님

## RBAC

- `jobs`: `watch` 추가
- `crondaemonruns`: `delete` 추가

## Upgrade

CRD(`crondaemonjobs`)와 RBAC 을 먼저 적용한 뒤 이미지를 교체. `POLL_INTERVAL` 환경변수는 watch 방식에서 쓰이지 않음.

# v0.4.0

실행 정의와 실제 실행 인스턴스를 분리하고, Prometheus/Alertmanager 기반 장애 진단 트리거를 공용 구조로 연결한 버전입니다.

## Architecture change

기존:

```text
CronDaemonJob -> Worker Jobs -> Completion
```

v0.4.0:

```text
CronDaemonJob --schedule--> CronDaemonRun
Manual -------------------> CronDaemonRun
Alertmanager -> adapter ---> CronDaemonRun
                              |
                              v
                         Worker Jobs
                              |
                         Completion
```

## Added

- `CronDaemonRun` (`cdjr`) CRD
- Schedule / Manual / Alertmanager trigger 통합 실행 모델
- `CronDaemonRun.status` 실행 이력
- explicit `targets.nodes`
- target nodes는 CronDaemonJob `nodeSelector`를 확장하지 않고 축소만 수행
- trigger metadata
  - type
  - source
  - reason
  - fingerprint
  - firedAt
- `spec.triggerPolicy.cooldownSeconds`
- same fingerprint cooldown -> `SkippedCooldown`
- Worker/Completion에 trigger context 환경변수 주입
- optional `alert-adapter` mode
- standard Alertmanager webhook parsing
- alert labels:
  - `cdj_job`
  - `cdj_namespace`
  - `cdj_target_node`
  - `cdj_target_nodes`
- deterministic Alertmanager Run name for webhook retry idempotency
- resolved alert ignore
- optional `WEBHOOK_TOKEN`
- Alert adapter separate SA/RBAC/Deployment/Service
- PrometheusRule and Alertmanager configuration samples
- manual-run sample

## Preserved boundaries

- Operator에는 Gitea/Markdown/Slack 비즈니스 로직 없음
- Alert 이름을 Operator/adapter 코드에 하드코딩하지 않음
- hostAccess는 Worker-only, read-only
- privileged/hostPID/hostNetwork 자동 부여 없음
- Completion pod-log RBAC는 별도 workload 책임
- Alert adapter는 `CronDaemonRun create`만 허용

## Compatibility note

`CronDaemonJob` YAML의 `jobTemplate`, `completionTemplate`, `hostAccess`는 v0.3.0과 호환됩니다. 다만 실행 상태의 상세 정보는 이제 `CronDaemonJob.status`가 아니라 `CronDaemonRun.status`에 기록됩니다.

## Validation

- schedule creates CronDaemonRun instead of Worker Jobs
- manual/alert Run -> Ready node fan-out
- explicit target narrowing
- cooldown/deduplication
- AllFinished completion
- host root read-only injection
- completion host isolation
- Alertmanager firing webhook -> Run create
- resolved alert ignored
- `go test ./...`
- `go vet ./...`
- Linux amd64 static build
- YAML parse validation
