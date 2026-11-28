using System.ComponentModel;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace LogStreaming.Source;

internal static partial class WindowsFileIdentity
{
    public static string Read(SafeFileHandle handle)
    {
        const int FileIdInfo = 18;
        if (!GetFileInformationByHandleEx(handle, FileIdInfo, out var info, (uint)Marshal.SizeOf<FileIdentityInfo>()))
            throw new IOException("Unable to identify the source file.", new Win32Exception(Marshal.GetLastPInvokeError()));

        return $"{info.VolumeSerialNumber:x16}:{info.FileIdLow:x16}{info.FileIdHigh:x16}";
    }

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool GetFileInformationByHandleEx(SafeFileHandle handle, int informationClass,
        out FileIdentityInfo information, uint bufferSize);

    [StructLayout(LayoutKind.Sequential)]
    private struct FileIdentityInfo
    {
        public ulong VolumeSerialNumber;
        public ulong FileIdLow;
        public ulong FileIdHigh;
    }
}
