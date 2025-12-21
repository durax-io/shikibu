# Release Process

## Prerequisites

- RubyGems.org account
- Trusted Publisher configured

## Trusted Publisher Setup (First Time Only)

1. Go to [Pending Trusted Publisher](https://rubygems.org/profile/oidc/pending_trusted_publishers)
2. Click "Create" and fill in:
   - **Gem name**: `shikibu`
   - **Repository owner**: `durax-io`
   - **Repository name**: `shikibu`
   - **Workflow filename**: `release.yml`
   - **Environment**: (leave empty)
3. Click "Create Pending trusted publisher"

## Release Steps

### 1. Update Version

```bash
vim lib/shikibu/version.rb
```

```ruby
module Shikibu
  VERSION = '0.1.0'  # Update to new version
end
```

### 2. Update CHANGELOG (optional)

```bash
vim CHANGELOG.md
```

### 3. Commit

```bash
git add lib/shikibu/version.rb CHANGELOG.md
git commit -m "v0.1.0"
```

### 4. Create Tag and Push

```bash
git tag v0.1.0
git push origin main
git push origin v0.1.0
```

### 5. Verify

- Check workflow at [GitHub Actions](https://github.com/durax-io/shikibu/actions)
- Verify release at [RubyGems.org](https://rubygems.org/gems/shikibu)

## Troubleshooting

### GitHub Actions Failure

1. Check Actions logs
2. Verify Trusted Publisher settings (repository owner, name, workflow filename)
3. Ensure `id-token: write` permission is set

### Gem Build Failure

```bash
# Test build locally
bundle exec rake build
```
