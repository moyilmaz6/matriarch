{{- define "matriarch.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "matriarch.rules" -}}
- apiGroups: [""]
  resources: [pods, persistentvolumeclaims]
  verbs: [list, create, patch, delete]
- apiGroups: [""]
  resources: [services, secrets]
  verbs: [get, list, create, update, patch, delete]
- apiGroups: [""]
  resources: [configmaps]
  verbs: [list, create, update, patch, delete]
- apiGroups: [""]
  resources: [events]
  verbs: [create]
- apiGroups: [policy]
  resources: [poddisruptionbudgets]
  verbs: [get, list, create, update, patch, delete]
- apiGroups: [matriarch.moyilmaz.com]
  resources: [postgreses]
  verbs: [list]
- apiGroups: [matriarch.moyilmaz.com]
  resources: [postgreses/status]
  verbs: [update]
- apiGroups: [cert-manager.io]
  resources: [certificates]
  verbs: [get, list, create, update, patch, delete]
{{- end -}}
