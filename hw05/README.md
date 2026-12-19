# Kubernetes

[Отчёт](report.pdf) · [Журналы](logs) · [Снимки терминала с сохранённым выводом kubectl](screenshots)

Запуск из этой папки в PowerShell. Нужны Docker Desktop с Linux-контейнерами, kind 0.27, kubectl и input/course.csv. Используйте отдельный локальный кластер. У RustFS учебные ключи, данные живут до удаления Pod. В эксперименте Docker видел 20 CPU.

~~~powershell
(Get-Content kind.template.yaml -Raw).Replace("INPUT_PATH", (Resolve-Path input).Path.Replace("\","/")) | Set-Content kind.yaml -Encoding ascii
$env:KUBECONFIG="$PWD/kubeconfig"
kind create cluster --name de5 --config kind.yaml --image kindest/node:v1.32.2 --kubeconfig $env:KUBECONFIG
docker build -t de-pairs:v1 .
docker pull rustfs/rustfs:1.0.1
docker save --platform linux/amd64 -o images.tar de-pairs:v1 rustfs/rustfs:1.0.1
cmd.exe /d /c "docker exec -i de5-control-plane ctr -n k8s.io images import --platform linux/amd64 - < images.tar"
kubectl apply -f manifests/oom.json
kubectl apply -f manifests/measure.json
kubectl wait --for=condition=complete job/measure --timeout=300s
kubectl get pods
kubectl logs job/measure
~~~

Проверьте OOMKilled и пик RSS. В этом запуске 12 640 КиБ × 1,25 с округлением вверх дали 16 МиБ. При другом пике пересоберите манифесты командой python manifests.py 16Mi, подставив свой предел.

~~~powershell
kubectl apply -f manifests/storage.json -f manifests/rustfs.json
kubectl wait --for=condition=Ready pod/rustfs --timeout=120s
foreach ($job in 'tuned','upload','split','merge') {
  kubectl apply -f "manifests/$job.json"
  kubectl wait --for=condition=complete "job/$job" --timeout=600s
  if ($LASTEXITCODE) { throw $job }
  kubectl logs -l "job-name=$job" --prefix --tail=-1
}
kubectl create namespace de-schedule
kubectl apply -f manifests/de-low.json -f manifests/de-high.json -f manifests/low.json
kubectl -n de-schedule wait --for=condition=Ready pod/low
kubectl apply -f manifests/waiting.json
Start-Sleep 5
kubectl -n de-schedule describe pod waiting
kubectl delete -f manifests/waiting.json
kubectl apply -f manifests/high.json
kubectl -n de-schedule wait --for=condition=Ready pod/high --timeout=120s
kubectl -n de-schedule get events --sort-by=.metadata.creationTimestamp
kubectl delete -f manifests/high.json
kubectl apply -f manifests/quota.json
Start-Sleep 5
kubectl apply -f manifests/quota-test.json
~~~

Последний запрос должен получить Forbidden. На другой машине подберите запросы CPU в scheduling.py так, чтобы low и high по отдельности помещались на узле, а low вместе с waiting или high превышал свободный ресурс. Затем выполните python scheduling.py до создания Pod.
