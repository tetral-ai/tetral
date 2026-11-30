FROM docker.io/library/golang:1.26.11-alpine@sha256:ae52b5bc6ed045a9ed26ab03dc19327a802a9cc9aa8b27ed57f5c6b60579b0bb AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ \
      ./services/api/cmd/tetral-api \
      ./cmd/tetral-db-prepare \
      ./services/auth/cmd/tetral-auth \
      ./services/auth/cmd/tetral-auth-policy \
      ./cmd/tetral-bootstrap \
      ./services/bridge/cmd/bridge-api \
      ./services/job-runner/cmd/job-runner \
      ./services/cleanup/cmd/tetral-cleanup \
      ./services/event-stream/cmd/event-stream \
      ./services/computer-hub/cmd/tetral-computer-hub \
      ./services/git-proxy/cmd/git-proxy \
      ./services/queue/cmd/tetral-queue

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=build /out/ /usr/local/bin/
