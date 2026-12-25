Source: DocumentDrivenDX/umf repository, git tag umf-v0.10.18. Upstream has since removed
that tag. The released tags umf-v0.10.22 to umf-v0.10.24 carry a different transform schema
(SHA-256 2fdda0d852ad099209ba1985da10ad882d1f6785725536030cc217ad26a48d40).
Path: spec/extensions/transform/schema.json
SHA-256: 820ef3558b912682c024d9d1df91c54de74204879cbd704b54b161468715849c
The copy ships inside the package, at
`packages/umf-transform/src/umf_transform/transform.schema.json`, because the Excel
import checks edited documents against it.
