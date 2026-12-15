# Run from the release output directory after verifying SHA256SUMS.
version = ARGV.fetch(0)
checksums = File.readlines("SHA256SUMS").map(&:split)
template = File.read(File.join(__dir__, "cabby.rb.tmpl"))
formula = template.gsub("@VERSION@", version).gsub(/@([\w-]+)@/) do
  file = "cabby-#{version}-#{Regexp.last_match(1)}.tar.gz"
  matches = checksums.select { |_, name| name == file }
  abort "Expected one SHA256SUMS entry for #{file}" unless matches.size == 1 && matches.first.first.match?(/\A[0-9a-f]{64}\z/)

  matches.first.first
end
File.write("cabby.rb", formula)
