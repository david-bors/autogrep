ARG GO_VERSION=1.23.0
FROM golang:${GO_VERSION}-alpine AS builder

WORKDIR /running_workspace

RUN apk add --no-cache git gcc musl-dev

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build -o /bin/reaper ./cmd/reaper
RUN go build -o /bin/consumer ./cmd/consumer
RUN go build -o /bin/hoarder ./cmd/hoarder
RUN go build -o /bin/inspector ./cmd/inspector
RUN go build -o /bin/keygen ./cmd/keygen

FROM alpine:3.18

RUN apk add --no-cache git bash grep

COPY --from=builder /bin/reaper /bin/reaper
COPY --from=builder /bin/consumer /bin/consumer
COPY --from=builder /bin/hoarder /bin/hoarder
COPY --from=builder /bin/inspector /bin/inspector
COPY --from=builder /bin/keygen /bin/keygen

RUN apk add --no-cache git bash grep python3 py3-pip curl unzip

RUN pip3 install semgrep

CMD ["/bin/sh"] 