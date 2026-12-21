{{- define "rivers-armada-worker.labels" -}}
app.kubernetes.io/managed-by: Helm
app.kubernetes.io/part-of: rivers
app.kubernetes.io/component: armada-worker
{{- end -}}

{{/*
Which storage Secret this chart creates: "postgresql", "surrealdb" or "" when
both already exist in the cluster. Fails on a setup that cannot be meant.
*/}}
{{- define "rivers-armada-worker.createdSecret" -}}
{{- $pg := .Values.storage.postgresql -}}
{{- $s := .Values.storage.surrealdb -}}
{{- $pgInline := or $pg.url $pg.secretName -}}
{{- $sInline := or $s.username $s.password -}}
{{- if and (or $pg.existingSecret $pgInline) (or $s.existingSecret $sInline) -}}
{{ fail "set storage.postgresql or storage.surrealdb, not both: step pods use the home cluster's one storage backend" }}
{{- end -}}
{{- if and $pg.existingSecret $pgInline -}}
{{ fail "storage.postgresql.existingSecret is set: leave secretName and url empty, the chart creates no Secret then" }}
{{- end -}}
{{- if and $s.existingSecret $sInline -}}
{{ fail "storage.surrealdb.existingSecret is set: leave username and password empty, the chart creates no Secret then" }}
{{- end -}}
{{- if $pgInline -}}
{{- if not (and $pg.url $pg.secretName) -}}
{{ fail "storage.postgresql needs both secretName (the home chart's postgresql.existingSecret) and url" }}
{{- end -}}
postgresql
{{- else if $sInline -}}
{{- if not (and $s.username $s.password) -}}
{{ fail "storage.surrealdb needs both username and password" }}
{{- end -}}
surrealdb
{{- else if not (or $pg.existingSecret $s.existingSecret) -}}
{{ fail "no storage configured: step pods cannot start without the storage Secret. Set storage.postgresql or storage.surrealdb (or their existingSecret, when the Secret is managed elsewhere)" }}
{{- end -}}
{{- end -}}
