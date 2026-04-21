```
podman run -p 9000:9000 -p 9001:9001 ^
  --name minio ^
  -v "C:\Users\Oliver\IdeaProjects\imagesrv\infrastructure\s3":/data ^
  -e "MINIO_ROOT_USER=admin" ^
  -e "MINIO_ROOT_PASSWORD=password123" ^
  quay.io/minio/minio server /data --console-address ":9001"
  
```