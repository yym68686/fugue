# Fugue CLI 发布

GitHub 保留上游 Git 历史。Forge 定时拉取分支和标签，运行[仓库内的工作流](../.forge/workflows/cli.yml)。Fugue 控制面只由 [Native Release Manager](../deploy/native/README.md) 更新。即使 Forge 暂停服务，也可独立修复控制面。

## 发布步骤

1. 按正常流程更新 `main`，若变更涉及控制面，仍需在同一提交中附带对应的发布意图。确认 [镜像仓库](https://forge.fugue.pro/yym68686/fugue) 的提交 SHA 与上游相同。
2. 在 [Forge Actions](https://forge.fugue.pro/yym68686/fugue/actions) 检查该 SHA 的测试、真实 Caddy 验证和打包步骤。每次推送都完整构建并核验所有平台。测试后检查工作区，打包后从每个二进制读取 Go 构建信息，要求提交 SHA、程序路径和目标平台一致且工作区干净。主分支自动运行的 `fugue-cli-dist` 仅保留三份校验清单，避免频繁推送占满服务端存储。需要下载开发版时，在同一工作流上手动运行。手动运行和版本标签都保留 10 个压缩包及 3 份清单。运行制品保留三天，正式发布文件独立保存。
3. 选择未使用的语义化版本，在验证过的提交上创建带注释的标签，推送这一个标签。示例中的变量由发布者填写。

   ```sh
   git tag -a "$VERSION" "$COMMIT" -m "Fugue CLI $VERSION"
   git push origin "refs/tags/$VERSION"
   ```

4. 标签会触发新的构建。只有主分支历史中的提交能通过检出校验。独立的发布任务使用本次运行的制品和短期写入令牌。上传的 10 个压缩包和 3 份校验清单必须全部回读一致，草稿才会公开。带有连字符的版本作为预发布处理。
5. 检查 [Forge Releases](https://forge.fugue.pro/yym68686/fugue/releases) 的标签和文件。运行 `fugue version --check-latest --json`，使用 `fugue upgrade` 自升级，再核对本地版本和提交。

## 排查与恢复

按顺序核对上游引用、镜像引用、任务排队与运行器在线状态、测试日志、制品、草稿和已公开版本。遇到故障先查对应步骤的证据。不要移动已公开的标签。上传中断的同版本草稿可以在确认制品相同时继续，已有文件的内容不一致会中止发布。构建过期后应重新运行整个标签工作流。

常规升级从 Forge 读取版本。迁移前的旧版缺失时会查找 GitHub 发布记录。设置 `FUGUE_INSTALL_REPO=owner/repository` 可以选择 GitHub 上的独立归档。GitHub 兼容副本须从验证过的制品同步，不能另行编译。不要向运行器提供 GitHub 个人凭据、Fugue 管理权限或原生发布器权限。
