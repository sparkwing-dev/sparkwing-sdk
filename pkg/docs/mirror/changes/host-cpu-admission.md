### Fixed

- **admission:** Account for CPU used between host samples
  External programs that exit between readings now contribute to macOS host
  pressure. A registered command's measured CPU counts toward its job through
  exit, including when registration or exit occurs during a sample.
