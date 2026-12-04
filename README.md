# CronDaemonJob Operator v0.7.0

`CronDaemonJob`은 **대상 Kubernetes Node마다 일회성 Job을 fan-out**하고, 필요하면 모든 Worker가 끝난 뒤 **Completion Job 하나**를 실행하는 범용 Operator입니다.

v0.5.0부터 실행 정의와 실행 인스턴스를 분리합니다.

- `CronDaemonJob` = 무엇을/어디서/언제 실행할지 정의
- `CronDaemonRun` = 실제 1회 실행 인스턴스
- `alert-adapter` = optional Alertmanager webhook -> `CronDaemonRun` 변환기

Operator는 Gitea, Markdown, Slack, 리포트 포맷 같은 업무 로직을 알지 않습니다.

## Architecture

```text
                           Trigger layer

      Cron schedule             Manual               Alertmanager
           |                      |                       |
           |               kubectl create                v
           |                      |                alert-adapter
           |                      |                       |
           +----------------------+-----------------------+
                                  |
                                  v
                           CronDaemonRun
                                  |
                                  v
                       CronDaemonJob Operator
                                  |
                      target node resolution
                                  |
                 +----------------+----------------+
                 v                v                v
              node-01          node-02          node-03
             Worker Job       Worker Job       Worker Job
                 |                |                |
                 +----------------+----------------+
                                  |
                         optional Completion
                                  |
                       Gitea / Slack / API / etc.
```

상시 실행 리소스는 기본적으로 Operator Pod 1개입니다. Alertmanager 연동을 사용할 때만 `alert-adapter` Pod 1개를 추가합니다. Worker/Completion은 Run이 있을 때만 일회성 Job으로 생성됩니다.

## Design boundary

### Operator responsibility

- cron schedule 계산
- scheduled `CronDaemonRun` 생성
- `CronDaemonRun` lifecycle 관리
- `CronDaemonJob.nodeSelector` 기반 대상 Node 결정
- Run의 explicit node target으로 대상 축소
- Node별 Worker Job fan-out
- Worker 성공/실패 추적
- optional Completion Job 실행
- trigger fingerprint cooldown/deduplication
- status 기록

### Workload responsibility

- 노드에서 실제로 무엇을 수집/실행할지
- Worker 결과 포맷
- Worker log 해석
- 결과 집계
- Gitea/Slack/API publish
- 장애 판정 규칙

### Alert adapter responsibility

- Alertmanager webhook 수신
- `cdj_job` label 확인
- optional target node 추출
- Alertmanager fingerprint를 Run trigger에 전달
- `CronDaemonRun` 생성

Alert 이름과 진단 작업의 매핑은 Operator 코드가 아니라 **Prometheus alert rule label**에서 정의합니다.

---

# CRD 1: CronDaemonJob

```yaml
apiVersion: crondaemonjob.io/v1alpha1
kind: CronDaemonJob
metadata:
  name: node-memory-diagnosis
  namespace: cron-daemon-job-system
spec:
  schedule: "0 3 * * *"
  timeZone: Asia/Seoul

  nodeSelector: {}
  onlyReady: true
  startingDeadlineSeconds: 300

  triggerPolicy:
    cooldownSeconds: 1800

  hostAccess:
    enabled: true
    mountPath: /host
    recursiveReadOnly: Disabled

  jobTemplate:
    spec:
      backoffLimit: 0
      ttlSecondsAfterFinished: 86400
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: worker
              image: busybox:1.36
              command: ["/bin/sh", "/scripts/diagnose.sh"]
```

`jobTemplate.spec`와 `completionTemplate.spec`는 Kubernetes `batch/v1 JobSpec`을 그대로 전달합니다.

## Trigger cooldown

`spec.triggerPolicy.cooldownSeconds`는 `CronDaemonRun.spec.trigger.fingerprint`가 있을 때만 적용됩니다.

```yaml
triggerPolicy:
  cooldownSeconds: 1800
```

동일한 진단 정의 + 동일 fingerprint의 이전 Run이 30분 이내에 있으면 새 Run은:

```text
SkippedCooldown
```

으로 종료됩니다.

Schedule/Manual처럼 fingerprint가 없는 Run은 영향을 받지 않습니다.

---

# CRD 2: CronDaemonRun

실제 한 번의 실행을 나타냅니다.

## Manual run

```yaml
apiVersion: crondaemonjob.io/v1alpha1
kind: CronDaemonRun
metadata:
  name: node-memory-diagnosis-manual-001
  namespace: cron-daemon-job-system
spec:
  jobRef: node-memory-diagnosis
  trigger:
    type: Manual
    source: kubectl
    reason: incident-investigation
```

전체 대상 Node가 아니라 특정 Node만 실행하려면:

```yaml
spec:
  jobRef: node-memory-diagnosis
  trigger:
    type: Manual
    source: kubectl
  targets:
    nodes:
      - worker-03
```

`targets.nodes`는 **CronDaemonJob의 nodeSelector를 확장하지 않습니다.** 정의가 허용한 Node 집합을 더 좁히는 역할만 합니다. 최초 선택된 Node 목록은 Run status의 `resolvedNodes`로 고정되므로, 실행 도중 새 Node가 클러스터에 합류해도 이미 시작한 Run에 뒤늦게 추가되지 않습니다.

## Run status

```bash
kubectl get cdjr -n cron-daemon-job-system
```

예:

```text
NAME                                  JOB                    TRIGGER        PHASE        TARGETS   OK   FAIL
node-memory-diagnosis-20260910-0300   node-memory-diagnosis  Schedule       Completed    7         7    0
node-memory-diagnosis-alert-...       node-memory-diagnosis  Alertmanager   Completed    1         1    0
node-memory-diagnosis-manual-001      node-memory-diagnosis  Manual         Running      1         0    0
```

대표 phase:

```text
Pending
Running
Completing
Completed
CompletedWithFailures
Failed
NoTargets
SkippedCooldown
InvalidSpec
InvalidDefinition
DefinitionNotFound
```

---

# Schedule execution

v0.5.0에서는 `CronDaemonJob` scheduler가 Worker Job을 직접 만들지 않습니다.

```text
03:00
  |
  v
CronDaemonJob
  |
  +--> CronDaemonRun: node-memory-diagnosis-20260910-0300
             |
             v
        Run controller
             |
          Worker × N
```

이 때문에 Schedule / Manual / Alertmanager 모두 동일한 실행 경로와 status 모델을 사용합니다.

---

# Probe trigger

스케줄·수동·Alertmanager 외에, **probe** 로 실행 여부를 판단할 수 있음. probe 는 operator 가 자체 스케줄로 띄우는 작은 Job 이고, 무엇을 볼지는 probe 컨테이너가 결정함(파일, HTTP 응답, git 저장소의 요청 파일 등). operator 는 결과만 읽음.

```yaml
spec:
  schedule: "0 6 * * *"
  probes:
    - name: request
      schedule: "30 * * * *"        # spec.timeZone 기준
      jobTemplate:
        spec:
          template:
            spec:
              containers:
                - name: probe
                  image: busybox:1.36
                  command: ["/bin/sh", "-c", "[ -e /shared/run-now ] && echo requested > /dev/termination-log; exit 0"]
```

규칙:

- probe Job 이 **성공(exit 0)** 하고 종료 메시지(`/dev/termination-log`)가 비어 있지 않으면 `CronDaemonRun` 을 1개 생성
  - 1번째 줄 → `trigger.reason`
  - 2번째 줄(선택) → `trigger.fingerprint` (`triggerPolicy.cooldownSeconds` 적용 대상)
  - `trigger.type: Probe`, `trigger.source: <probe 이름>`
- 종료 메시지가 비었으면 아무 일도 없음. probe 가 실패하면 실행하지 않고 `status.probes.<이름>.lastResult: Failed` 로만 남김
- 같은 정의의 Run 이 진행 중이면 끝날 때까지 기다렸다가 생성
- 이전 probe Job 이 아직 돌고 있으면 새 probe 를 띄우지 않음
- probe 결과는 한 번만 처리됨 (`status.probes.<이름>.lastJob`). "요청을 소비했다"는 표시(파일 삭제 등)는 probe 가 종료 메시지를 쓰기 **전에** 직접 수행할 것
- 기본값: `backoffLimit: 0`, `ttlSecondsAfterFinished: 3600`, `restartPolicy: Never`
- probe 컨테이너에는 `CDJ_NAME`, `CDJ_NAMESPACE`, `CDJ_ROLE=probe`, `CDJ_PROBE_NAME` 주입
- Job 이름: `<정의 이름>-probe-<probe 이름>-YYYYMMDD-HHMM` (63자 이내여야 함), 생성되는 Run 도 같은 이름

operator 는 probe 파드의 종료 메시지를 읽으므로 `pods` get/list 권한이 필요함 (`config/rbac/rbac.yaml`).

샘플: `config/samples/probe-trigger.yaml`

## Probe 켜기·끄기

probe 는 선택 사항이고, operator 이미지나 Deployment 를 바꾸지 않고 `CronDaemonJob` 정의만으로 켜고 끔.

```bash
# 끄기: spec.probes 제거 (스케줄 실행·수동 실행은 그대로)
kubectl -n <ns> patch crondaemonjobs.crondaemonjob.io <name> --type=json \
  -p '[{"op":"remove","path":"/spec/probes"}]'

# 스케줄만 변경: 평일 07:00~19:55, 5분마다
kubectl -n <ns> patch crondaemonjobs.crondaemonjob.io <name> --type=json \
  -p '[{"op":"replace","path":"/spec/probes/0/schedule","value":"*/5 7-19 * * 1-5"}]'

# 상태 확인
kubectl -n <ns> get crondaemonjobs.crondaemonjob.io <name> -o jsonpath='{.status.probes}'
```

- 스케줄은 5필드 cron 이며 범위(`7-19`), 간격(`*/5`), 목록(`1,3,5`), 요일(`1-5`)을 지원
- 요일을 제한하면 그 밖의 시간에 생긴 요청은 다음 probe 실행 때 처리됨
- probe 가 넘긴 사유는 Worker·Completion 컨테이너에 `CDJ_TRIGGER_REASON` 으로 전달되므로, 워크로드가 사유에 따라 추가 작업(예: 특정 파드 로그 수집)을 하도록 만들 수 있음. operator 는 사유를 해석하지 않음

# Alertmanager integration

`alert-adapter`는 Operator와 별도 Deployment입니다. 같은 작은 `cdj` 이미지에서 `alert-adapter` 모드로 실행하지만 RBAC과 Pod는 분리되어 있습니다.

```bash
make alert-adapter IMAGE=<registry>/cron-daemon-job:v0.7.0
```

Service endpoint:

```text
http://cdj-alert-adapter.cron-daemon-job-system.svc:8080/alerts
```

## Reserved alert labels

Alert rule에 아래 label을 사용합니다.

```text
cdj_job           required: 실행할 CronDaemonJob 이름
cdj_namespace     optional: CronDaemonJob namespace
cdj_target_node   optional: 단일 Kubernetes Node 이름
cdj_target_nodes  optional: comma separated Node 이름
```

예:

```yaml
labels:
  severity: warning
  cdj_job: node-memory-diagnosis
  cdj_namespace: cron-daemon-job-system
  cdj_target_node: '{{ $labels.node }}'
```

Adapter는 `alertname`을 `trigger.reason`, Alertmanager fingerprint를 `trigger.fingerprint`로 전달합니다.

resolved alert는 Run을 생성하지 않습니다.

## Alertmanager receiver fragment

```yaml
receivers:
  - name: cron-daemon-job
    webhook_configs:
      - url: http://cdj-alert-adapter.cron-daemon-job-system.svc:8080/alerts
        send_resolved: false
```

실제 route는 기존 Alertmanager routing 구조에 맞춰 `cdj_job` label을 가진 alert만 해당 receiver로 보내는 것을 권장합니다.

## Adapter authentication

`WEBHOOK_TOKEN` 환경변수를 지정하면 adapter는 다음 header를 요구합니다.

```text
Authorization: Bearer <token>
```

기본 manifest는 내부 ClusterIP 통신을 가정해서 token을 강제하지 않습니다. 외부에서 노출한다면 Secret + token 또는 별도 ingress 인증을 추가하세요.

---

# Read-only host root

노드 진단용 Worker는 opt-in으로 대상 Node의 `/`를 읽을 수 있습니다.

```yaml
hostAccess:
  enabled: true
  mountPath: /host
  recursiveReadOnly: Disabled
```

Operator가 Worker 첫 번째 container에 자동 주입:

```yaml
volumes:
  - name: cdj-host-root
    hostPath:
      path: /
      type: Directory

volumeMounts:
  - name: cdj-host-root
    mountPath: /host
    readOnly: true
```

환경변수:

```text
CDJ_HOST_ROOT=/host
```

Operator/Completion에는 hostPath를 자동 주입하지 않으며 `privileged`, `hostPID`, `hostNetwork`도 자동 활성화하지 않습니다.

> `/` read-only hostPath도 kubelet credential, runtime socket 등 민감한 노드 자원을 노출할 수 있습니다. trusted workload에만 사용하세요.

---

# Context injected into Worker

```text
CDJ_NAME
CDJ_NAMESPACE
CDJ_RUN_ID
CDJ_RUN_NAME
CDJ_ROLE=worker
CDJ_NODE_NAME
CDJ_TRIGGER_TYPE
CDJ_TRIGGER_SOURCE
CDJ_TRIGGER_REASON
CDJ_TRIGGER_FINGERPRINT
CDJ_HOST_ROOT                 # hostAccess 사용 시
```

Completion:

```text
CDJ_NAME
CDJ_NAMESPACE
CDJ_RUN_ID
CDJ_RUN_NAME
CDJ_ROLE=completion
CDJ_TRIGGER_TYPE
CDJ_TRIGGER_SOURCE
CDJ_TRIGGER_REASON
CDJ_TRIGGER_FINGERPRINT
CDJ_WORKER_LABEL_SELECTOR
```

---

# Incident-response model

추천 역할 분리는 다음과 같습니다.

```text
Detection
  Prometheus / node-exporter / kube-state-metrics / DCGM exporter
       |
       v
Alert routing
  Alertmanager
       |
       v
Trigger
  alert-adapter -> CronDaemonRun
       |
       v
Diagnosis
  CronDaemonJob Worker (read-only)
       |
       v
Aggregation
  Completion
       |
       +--> Gitea
       +--> Slack
       +--> Ticket/API
```

자동 remediation은 이 Operator의 기본 책임으로 넣지 않는 것을 권장합니다. read-only diagnosis와 write/privileged remediation을 별도 workload/policy로 분리하세요.

추천 진단 정의:

```text
node-daily-health
node-network-diagnosis
node-memory-diagnosis
node-storage-diagnosis
node-k8s-diagnosis
node-runtime-diagnosis
gpu-diagnosis
node-config-drift
node-incident-snapshot
```

---

# Installation

```bash
make test
make build

make docker-build IMAGE=<registry>/cron-daemon-job:v0.7.0
docker push <registry>/cron-daemon-job:v0.7.0

make manifests IMAGE=<registry>/cron-daemon-job:v0.7.0
kubectl apply -f config/install.yaml
```

Optional Alertmanager adapter:

```bash
make alert-adapter IMAGE=<registry>/cron-daemon-job:v0.7.0
```

Examples:

```bash
kubectl apply -f config/samples/busybox-basic.yaml
kubectl apply -f config/samples/busybox-host-readonly.yaml
kubectl apply -f config/samples/node-memory-diagnosis.yaml
kubectl apply -f config/samples/manual-run.yaml
```

---

# RBAC boundary

Operator:

```text
nodes                         get/list
jobs                          get/list/create
crondaemonjobs                get/list/watch
crondaemonjobs/status         get/patch/update
crondaemonruns                get/list/watch/create
crondaemonruns/status         get/patch/update
```

Alert adapter:

```text
crondaemonruns                create
```

Completion에서 Worker Pod log를 읽어야 하면 **Completion 전용 ServiceAccount**에 `pods get/list`, `pods/log get`을 따로 부여하세요. Operator 권한에는 `pods/log`가 없습니다.
