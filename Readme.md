| Setting | Test | UAT |
| --- | --- | --- |
| Cluster key | `d365_compute` | `d365_compute` |
| Runtime | `18.x-scala2.13` (Runtime 18 LTS) | `18.x-scala2.13` (Runtime 18 LTS) |
| Worker and default driver type | `r5d.xlarge` | `r5d.2xlarge` |
| Workers | Autoscale 1–4 | Autoscale 1–4 |
| Elastic disk | default | `enable_elastic_disk: true` |
| AWS attributes | default | `zone_id: us-east-1a`, `first_on_demand: 1`, `SPOT_WITH_FALLBACK` |
| Access mode | `DATA_SECURITY_MODE_DEDICATED` | `DATA_SECURITY_MODE_DEDICATED` |
| Runtime engine | `STANDARD` | `STANDARD` |