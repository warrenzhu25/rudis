# Homebrew Formula for Rudis (tap: warrenzhu25/homebrew-tap)
# Install:
#   brew tap warrenzhu25/tap
#   brew install rudis
#   rudis doctor

class Rudis < Formula
  desc "Thread-per-core Redis & Kafka-compatible in-memory data store in Rust"
  homepage "https://github.com/warrenzhu25/rudis"
  url "https://github.com/warrenzhu25/rudis/archive/refs/tags/v0.2.0.tar.gz"
  license "MIT"
  head "https://github.com/warrenzhu25/rudis.git", branch: "main"

  depends_on "rust" => :build

  def install
    system "cargo", "install", *std_cargo_args(path: ".")
  end

  service do
    run [opt_bin/"rudis", "--port", "6379", "--kafka-port", "9092", "--metrics-port", "9121"]
    keep_alive true
    working_dir var/"rudis"
    log_path var/"log/rudis.log"
    error_log_path var/"log/rudis.log"
  end

  test do
    assert_match "rudis", shell_output("#{bin}/rudis --version")
    assert_match "Rudis Doctor", shell_output("#{bin}/rudis doctor --no-connect")
  end
end
