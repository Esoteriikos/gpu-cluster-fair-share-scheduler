# Built from the repository root: docker build -f k8s/Dockerfile .
FROM golang:1.25 AS build
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY k8s ./k8s
WORKDIR /src/k8s
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /kube-scheduler ./cmd/kube-scheduler

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /kube-scheduler /kube-scheduler
ENTRYPOINT ["/kube-scheduler"]
