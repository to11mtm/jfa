using System;
using System.Collections.Generic;
using System.IdentityModel.Tokens.Jwt;
using System.Linq;
using System.Security;
using System.Security.Claims;
using System.Text;
using System.Threading.Tasks;
using LitJWT;
using LitJWT.Algorithms;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Identity;
using Microsoft.IdentityModel.Tokens;

namespace ClassLibrary1
{
    public class HasValueSentinel : Exception
    {
        public static readonly HasValueSentinel Instance = new HasValueSentinel();
    }
    public readonly struct TryOption<T>
    {
        private readonly Exception _exValue;
        public readonly T? Result;

        public TryOption(Exception error)
        {
            _exValue = error;
            Result = default!;
        }

        public TryOption(T result)
        {
            _exValue = HasValueSentinel.Instance;
            Result = result;
        }

        public static TryOption<T> Success(T value)
        {
            return new TryOption<T>(value);
        }

        public static TryOption<T> Error(Exception error)
        {
            return new TryOption<T>(error);
        }

        public static TryOption<T> None()
        {
            return default;
        }

        public bool IsNone()
        {
            return _exValue == null;
        }

        public bool IsSome()
        {
            return object.ReferenceEquals(_exValue, HasValueSentinel.Instance);
        }

        public bool IsError()
        {
            return _exValue != null && !object.ReferenceEquals(_exValue,HasValueSentinel.Instance);
        }
    }
    public class UserContextHolder
    {
        public TryOption<string> ActualUserId { get; set; }
        public TryOption<string> UserId { get; private set; }

        internal void SetUserIdsInternal(string impersonatingUserId, TryOption<string> actualUserId)
        {
            UserId = TryOption<string>.Success(impersonatingUserId);
            ActualUserId = actualUserId.IsNone()? UserId: actualUserId;
        }

        internal void SetNoUser()
        {
            UserId = noUser;
        }

        private static readonly TryOption<string> noUser = TryOption<string>.None();
    }

    public class AuthCheckHolderOptions
    {
        public string Issuer { get; set; }
        public string ExpectedType { get; set; }
    }

    public class AuthGenHolderOptions
    {
        public string Issuer { get; set; }
        public string Audience { get; set; }
        public double JwtExpirySeconds { get; set; }
    }

    public class FetchUserContextMiddleware : IMiddleware
    {
        public FetchUserContextMiddleware()
        {
        }
        public Task InvokeAsync(HttpContext context, RequestDelegate next)
        {
            throw new NotImplementedException();
        }
    }
    public class SetUserMiddleware : IMiddleware
    {
        private readonly UserContextHolder _holder;
        private readonly AuthCheckHolderOptions? _impersonationClaimOptions;

        public SetUserMiddleware(UserContextHolder holder, AuthCheckHolderOptions? impersonationClaimOptions)
        {
            _holder = holder;
            _impersonationClaimOptions = impersonationClaimOptions;
        }

        public async Task InvokeAsync(HttpContext context, RequestDelegate next)
        {
            var keyValue = context.User?.Identity?.Name;
            string? impersonatedUserId = null;
            if (_impersonationClaimOptions != null)
            {
                var expected = context.User.Claims.FirstOrDefault(a =>
                    _impersonationClaimOptions.Issuer == a.Issuer && a.Type = _impersonationClaimOptions.ExpectedType);
                impersonatedUserId = expected?.Value;
            }
            if (!string.IsNullOrWhiteSpace(keyValue))
            {
                _holder.SetUserIdsInternal(keyValue,
                    string.IsNullOrWhiteSpace(impersonatedUserId)
                        ? TryOption<string>.None()
                        : TryOption<string>.Success(impersonatedUserId));
            }
            await next(context);
        }
    }
    public class FactoryActivatedMiddleware : IMiddleware
    {
        private readonly AuthCheckHolderOptions _options;

        public FactoryActivatedMiddleware(UserContextHolder holder, AuthCheckHolderOptions options)
        {
            _options = options;
        }

        public async Task InvokeAsync(HttpContext context, RequestDelegate next)
        {
            var keyValue = context.User?.Identity?.Name;
            context.Request.
            if (context.User?.Claims != null)
            {
                var c = context.User.Claims.FirstOrDefault(a =>
                    a.Issuer == _options.Issuer && a.Type == _options.ExpectedType);
            }
            await next(context);
        }
    }

    public static class MoarClaimTypes
    {
        public static readonly string RoleSetPipeSeparated = "RoleSetPsv";
    }

    public interface IAllowedAlgSet
    {
        public IEnumerable<IJwtAlgorithm> AllowedAlgs { get; }
    }
    public class JwtSecurityTokenHandlerWrapper
{
    // Create an instance of JwtSecurityTokenHandler
    private readonly JwtSecurityTokenHandler _jwtSecurityTokenHandler;
    private readonly AuthGenHolderOptions _options;
    private readonly IJwtAlgorithm[] _allowedAlgSet;
    private readonly IJwtAlgorithm _encodeAlg;

    public JwtSecurityTokenHandlerWrapper(AuthGenHolderOptions options, IAllowedAlgSet allowedAlgSet, IJwtAlgorithm encodeAlg)
    {
        _jwtSecurityTokenHandler = new JwtSecurityTokenHandler();
        _options = options;
        _allowedAlgSet = allowedAlgSet.AllowedAlgs.ToArray();
        _encodeAlg = encodeAlg;
    }

    // Generate a JWT token based on user ID and role
    public string GenerateJwtToken(string userId, string role, string[]? roleSet)
    {
        // Retrieve the JWT secret from environment variables and encode it
        var key = Encoding.ASCII.GetBytes(Environment.GetEnvironmentVariable("JWT_SECRET")!);
        // Create claims for user identity and role
        var claims = new List<Claim>
            {
                new Claim(ClaimTypes.NameIdentifier, userId),
                new Claim(ClaimTypes.Role, role),
                new Claim(MoarClaimTypes.RoleSetPipeSeparated, roleSet != null && roleSet.Length>0 ? string.Join('|',roleSet):string.Empty)
            };

        // Create an identity from the claims
        var identity = new ClaimsIdentity(claims);

        // Describe the token settings
        var tokenDescriptor = new SecurityTokenDescriptor
        {
            Issuer = _options.Issuer,
            Audience = _options.Audience,
            Subject = identity,
            Expires = DateTime.UtcNow.AddSeconds(_options.JwtExpirySeconds),
            SigningCredentials = new SigningCredentials(new SymmetricSecurityKey(key), SecurityAlgorithms.HmacSha256Signature)
        };
        
        // Create a JWT security token
        var token = _jwtSecurityTokenHandler.CreateJwtSecurityToken(tokenDescriptor);

        // Write the token as a string and return it
        return _jwtSecurityTokenHandler.WriteToken(token);
    }

    // Validate a JWT token
    public TryOption<ClaimsPrincipal> TryValidateJwtToken(string token)
    {
        var res = new LitJWT.JwtDecoder(_allowedAlgSet).TryDecode<Dictionary<string, string>>(token, out var payload);
        if (res == DecodeResult.Success)
        {
            if (payload != null)
            {
                foreach (var keyValuePair in payload)
                {
                    if (keyValuePair.Key == "")
                    {
                        
                    }
                }
            }
        }
        else
        {
            //log result!
            return TryOption<ClaimsPrincipal>.Error(new SecurityException("Invalid token!"));
        }
        // Retrieve the JWT secret from environment variables and encode it
        var key = Encoding.ASCII.GetBytes(Environment.GetEnvironmentVariable("JWT_SECRET")!);

        try
        {
            // Create a token handler and validate the token
            var tokenHandler = new JwtSecurityTokenHandler();
            var claimsPrincipal = tokenHandler.ValidateToken(token, new TokenValidationParameters
            {
                ValidateIssuerSigningKey = true,
                ValidIssuer = Environment.GetEnvironmentVariable("JWT_ISSUER"),
                ValidAudience = Environment.GetEnvironmentVariable("JWT_AUDIENCE"),
                IssuerSigningKey = new SymmetricSecurityKey(key)
            }, out SecurityToken validatedToken);
            // Return the claims principal
            return TryOption<ClaimsPrincipal>.Success(claimsPrincipal);
        }
        catch (SecurityTokenExpiredException)
        {
            // Handle token expiration
            throw new ApplicationException("Token has expired.");
        }
    }
}
}