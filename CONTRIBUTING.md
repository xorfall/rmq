# Contributing to rmq

Thank you for your interest in contributing to rmq! This document provides guidelines for contributing to the project.

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/YOUR_USERNAME/rmq.git`
3. Create a new branch: `git checkout -b feature/your-feature-name`
4. Make your changes
5. Run tests and ensure they pass
6. Commit your changes with clear commit messages
7. Push to your fork: `git push origin feature/your-feature-name`
8. Create a pull request

## Development Setup

### Prerequisites

- Go 1.22 or higher
- RabbitMQ server (for integration tests)
- Make (optional, for using Makefile)

### Running RabbitMQ Locally

```bash
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

### Running Tests

```bash
# Run unit tests
go test -v ./...

# Run tests with coverage
go test -v -coverprofile=coverage.out ./...
go tool cover -html=coverage.out
```

### Running Examples

```bash
cd examples/basic
go run main.go
```

## Code Style

- Follow standard Go conventions and idioms
- Use `gofmt` to format your code
- Run `go vet` to check for common issues
- Add comments for exported types and functions (GoDoc format)
- Keep functions focused and testable

## Testing Guidelines

- Write tests for new features and bug fixes
- Aim for high test coverage (>80%)
- Use table-driven tests where appropriate
- Mock external dependencies (RabbitMQ) in unit tests
- Include integration tests for critical paths

## Pull Request Guidelines

1. **Keep PRs focused**: One feature or fix per PR
2. **Write clear descriptions**: Explain what changes you made and why
3. **Update documentation**: Update README.md if you change public APIs
4. **Add tests**: All new code should have tests
5. **Follow commit conventions**: Use clear, descriptive commit messages

### Commit Message Format

```
type: brief description

Longer explanation if needed.

Fixes #123
```

Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `chore`

## Reporting Issues

When reporting issues, please include:

- Go version (`go version`)
- RabbitMQ version
- Operating system
- Minimal code example to reproduce the issue
- Expected vs actual behavior
- Error messages and stack traces

## Feature Requests

Feature requests are welcome! Please:

- Check if the feature already exists or is planned
- Clearly describe the use case and benefits
- Consider providing a proof-of-concept implementation

## Questions?

- Open an issue for questions about usage
- Check existing issues and documentation first
- Be respectful and constructive

## License

By contributing, you agree that your contributions will be licensed under the MIT License.
