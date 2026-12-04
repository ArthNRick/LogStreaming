# LogStreaming

Replicação contínua de arquivos binários com .NET 10. A origem acompanha uma lista de arquivos e serve os bytes via HTTP/2. O receptor inicia as conexões, reproduz a hierarquia localmente e retoma cada geração a partir do último offset persistido.

## Executar localmente

Requer o SDK do .NET 10. A origem inicial é para Windows. O exemplo usa duas sessões PowerShell no diretório do repositório.

Na primeira sessão, configure e inicie a origem. O produtor real deve abrir o arquivo com um modo de compartilhamento que permita leitura.

```powershell
$originDirectory = Join-Path $env:TEMP 'LogStreaming-demo-origin'
New-Item -ItemType Directory -Path $originDirectory -Force | Out-Null
$inputFile = Join-Path $originDirectory 'app.log'
Add-Content -LiteralPath $inputFile -Value 'Primeira linha'

$env:Source__Files__0__Id = 'app'
$env:Source__Files__0__Path = $inputFile
$env:Source__Files__0__RelativePath = 'app/servico/app.log'
dotnet run --project src/LogStreaming.Source
```

Na segunda sessão, configure e inicie o receptor.

```powershell
$env:Receiver__BaseUrl = 'http://127.0.0.1:5080'
$env:Receiver__BackupRoot = Join-Path $env:TEMP 'LogStreaming-demo-backup'
dotnet run --project src/LogStreaming.Receiver
```

Em outra sessão, acrescente conteúdo para ver o arquivo correspondente crescer no destino.

```powershell
$inputFile = Join-Path $env:TEMP 'LogStreaming-demo-origin/app.log'
Add-Content -LiteralPath $inputFile -Value 'Linha nova'
```

O receptor cria `app/servico/app.log/<geracao>.bin` sob `Receiver__BackupRoot`. Cada geração tem um checkpoint ao lado. Configure um `Id` único e um `RelativePath` único para cada item da lista, usando `Source__Files__1__Id`, `Source__Files__1__Path` e `Source__Files__1__RelativePath` para o segundo arquivo. Use uma raiz de backup exclusiva por instância receptora.

## Protocolo e implantação

| Requisição | Resposta |
| --- | --- |
| `GET /files` | Catálogo JSON com ID do arquivo, caminho relativo, geração e estado. Gerações finalizadas incluem o tamanho em bytes. |
| `GET /files/{id}/generations/{generation}/stream?offset=0` | Corpo `application/octet-stream` com os bytes da geração a partir do offset solicitado. O receptor usa um stream HTTP/2 por geração e pode manter vários em paralelo. |

Um offset inválido retorna `400`. Um offset acima do tamanho observado retorna `409`. Uma geração desconhecida retorna `404` e uma geração reconhecida que perdeu disponibilidade retorna `410`.

A origem usa `FileSystemWatcher` para verificar os arquivos quando recebe notificações do Windows. Os streams que aguardam uma geração são sinalizados assim que ela cresce ou muda de estado. Uma verificação de segurança a cada 2 segundos cobre notificações perdidas e diretórios indisponíveis. Ajuste esse intervalo com `Source__PollIntervalMilliseconds`.

O receptor atualiza o catálogo a cada 500 ms por padrão, configurável em `Receiver__PollIntervalMilliseconds`. Ele acompanha até 64 gerações ativas em paralelo, além de uma vaga para transferir gerações encerradas. Se o catálogo exceder esse limite, ajuste `Receiver__MaxConcurrentStreams`.

O endpoint de desenvolvimento usa HTTP/2 sem TLS em `127.0.0.1:5080`. Para conectar duas máquinas com HTTPS, configure os endpoints do Kestrel na origem:

```text
Kestrel__Endpoints__Replication__Url=https://0.0.0.0:5080
Kestrel__Endpoints__Replication__Protocols=Http2
Kestrel__Endpoints__Replication__Certificate__Path=<caminho para o certificado PFX>
Kestrel__Endpoints__Replication__Certificate__Password=<segredo>
```

Use em `Receiver__BaseUrl` um endereço HTTPS cujo nome corresponda ao certificado confiável no receptor. Guarde a senha do PFX entre os segredos do ambiente de execução. Qualquer cliente que consiga alcançar o endpoint pode consultar o catálogo e ler os arquivos configurados. Com proxy, configure HTTP/2 até o Kestrel e verifique o buffering e os timeouts de respostas persistentes.

### HTTP/2 sem TLS na rede local

Para usar `h2c` entre dois servidores, habilite `AllowRemoteHttp` em ambos. No exemplo, `192.168.10.20` é o IP de A na rede de replicação. Use o IP real e mantenha também a lista de arquivos e o diretório de backup configurados conforme o exemplo local.

Na origem A, configure o endpoint HTTP.

```powershell
$env:Source__AllowRemoteHttp = 'true'
$env:Kestrel__Endpoints__Replication__Url = 'http://192.168.10.20:5080'
$env:Kestrel__Endpoints__Replication__Protocols = 'Http2'
dotnet run --project src/LogStreaming.Source
```

No receptor B, configure a URL da origem.

```powershell
$env:Receiver__AllowRemoteHttp = 'true'
$env:Receiver__BaseUrl = 'http://192.168.10.20:5080'
dotnet run --project src/LogStreaming.Receiver
```

O tráfego desse endpoint segue em texto claro. Use uma rede isolada ou protegida por IPsec e restrinja no firewall de A a porta de replicação ao IP de B. Se houver proxy HTTP nas variáveis de ambiente de B, inclua o endereço de A em `NO_PROXY` para conectar direto.

## Testar

```powershell
dotnet build LogStreaming.slnx
dotnet run --project tests/LogStreaming.Tests --no-build
```

A suíte executa cenários de integração com processos locais e retorna código diferente de zero se um cenário falhar.

## Garantias e limites

- A origem abre os arquivos somente para leitura, permitindo leitura, escrita e exclusão compartilhadas. Se o produtor negar compartilhamento de leitura, o arquivo fica pendente até ficar acessível. Um produtor que requer acesso exclusivo também pode ter de aguardar o leitor liberar o handle.
- O acompanhamento cobre arquivos que crescem por acréscimo. Bytes ainda retidos em buffers privados do produtor só aparecem quando se tornam visíveis no sistema de arquivos. Reescritas de bytes antigos, inclusive truncamentos seguidos de recrescimento entre observações, podem passar despercebidas.
- Quando o arquivo é renomeado, a origem acompanha o handle antigo e finaliza a geração na primeira verificação após pelo menos 500 ms sem crescimento observado. Ajuste esse período com `Source__RotationQuietMilliseconds`. Depois, a geração fica disponível no mesmo processo por até 600 segundos, com limite de oito gerações anteriores por arquivo. Ajuste esses limites com `Source__RetiredGenerationRetentionSeconds` e `Source__MaxRetiredGenerationsPerFile`.
- Use `Source__StateDirectory` para preservar as identidades das gerações atuais após um reinício da origem. O padrão é `.logstreaming-source` sob o diretório de execução. Gerações já rotacionadas dependem do processo que as identificou. Um arquivo que desapareceu ou foi substituído durante a parada pode deixar bytes pendentes irrecuperáveis nesta versão.
